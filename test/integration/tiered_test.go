package integration

import (
	"context"
	"fmt"
	"sort"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"

	"tierlog/client"
	"tierlog/client/producer"
	pb "tierlog/gen/tierlog/v1"
	"tierlog/internal/broker"
	"tierlog/internal/failpoint"
	"tierlog/internal/metrics"
	"tierlog/internal/storage"
	"tierlog/internal/testcluster"
	"tierlog/internal/tiered"
)

func tieredOpts() testcluster.Options {
	return testcluster.Options{SegmentBytes: 2048, LocalRetention: time.Millisecond}
}

// produceN sends n acks=all records "v-<i>" padded to ~200 bytes and returns the acked values.
func produceN(t *testing.T, ctx context.Context, c *testcluster.Cluster, topic string, from, n int) map[string]bool {
	t.Helper()
	p, err := producer.New(ctx, producer.Config{Bootstrap: c.Bootstrap(), Acks: producer.AcksAll, DeliveryTimeout: 30 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	acked := map[string]bool{}
	for i := from; i < from+n; i += 10 {
		var batch []producer.Record
		for j := i; j < i+10 && j < from+n; j++ {
			v := fmt.Sprintf("v-%06d-%0180d", j, 0)
			batch = append(batch, producer.Record{Topic: topic, Partition: 0, Value: []byte(v)})
		}
		if _, err := p.SendBatch(ctx, batch); err != nil {
			t.Fatalf("produce: %v", err)
		}
		for _, r := range batch {
			acked[string(r.Value)] = true
		}
	}
	return acked
}

func partitionOn(c *testcluster.Cluster, id int32, topic string) *broker.Partition {
	n := c.BrokerByID(id)
	if n == nil {
		return nil
	}
	b := n.Broker()
	if b == nil {
		return nil
	}
	return b.Partition(broker.TP{Topic: topic, Partition: 0})
}

func remoteEnd(segs []*pb.RemoteSegment) int64 {
	end := int64(-1)
	for _, s := range segs {
		if s.State == pb.RemoteSegmentState_COMMITTED && s.EndOffset > end {
			end = s.EndOffset
		}
	}
	return end
}

// assertNoUntieredDeletes checks the core tiering invariant on every live
// replica: everything below the local start is recorded in the controller.
func assertNoUntieredDeletes(t *testing.T, c *testcluster.Cluster, ctx context.Context, topic string) {
	t.Helper()
	st := c.Partition(ctx, topic, 0)
	end := remoteEnd(c.RemoteSegments(topic, 0))
	for _, id := range st.Replicas {
		p := partitionOn(c, id, topic)
		if p == nil {
			continue
		}
		ls := p.Log().LocalStartOffset()
		if ls > 0 && ls-1 > end && ls > st.LogStartOffset {
			t.Fatalf("broker %d deleted local data up to %d but the controller only records up to %d", id, ls-1, end)
		}
	}
}

// committedRemoteSegments returns the COMMITTED segments of segs, sorted by base offset.
func committedRemoteSegments(segs []*pb.RemoteSegment) []*pb.RemoteSegment {
	var committed []*pb.RemoteSegment
	for _, s := range segs {
		if s.State == pb.RemoteSegmentState_COMMITTED {
			committed = append(committed, s)
		}
	}
	sort.Slice(committed, func(i, j int) bool { return committed[i].BaseOffset < committed[j].BaseOffset })
	return committed
}

// assertRemoteCoverageContiguous checks that the committed remote segments of
// a partition cover every offset starting at 0 with no gaps. Overlap is
// fine: after a failover, a new leader with different segment.bytes may
// re-upload a range the old leader already committed.
func assertRemoteCoverageContiguous(t *testing.T, segs []*pb.RemoteSegment) {
	t.Helper()
	committed := committedRemoteSegments(segs)
	if len(committed) == 0 {
		return
	}
	if committed[0].BaseOffset != 0 {
		t.Fatalf("remote coverage does not start at offset 0: first committed segment base %d", committed[0].BaseOffset)
	}
	end := committed[0].EndOffset
	for _, s := range committed[1:] {
		if s.BaseOffset > end+1 {
			t.Fatalf("gap in remote coverage: segment base %d follows covered end %d", s.BaseOffset, end)
		}
		if s.EndOffset > end {
			end = s.EndOffset
		}
	}
}

// hasOverlappingRemoteSegments reports whether any two committed segments
// overlap, i.e. a later segment (by base offset) starts at or before an
// earlier one's covered end.
func hasOverlappingRemoteSegments(segs []*pb.RemoteSegment) bool {
	end := int64(-1)
	for _, s := range committedRemoteSegments(segs) {
		if end >= 0 && s.BaseOffset <= end {
			return true
		}
		if s.EndOffset > end {
			end = s.EndOffset
		}
	}
	return false
}

// unreferencedObjects lists objects not referenced by committed metadata.
func unreferencedObjects(t *testing.T, c *testcluster.Cluster, topic string) []string {
	t.Helper()
	ref := map[string]bool{}
	for _, s := range c.RemoteSegments(topic, 0) {
		ref[s.ObjectKey] = true
	}
	objs, err := c.Store().List(context.Background(), tiered.PartitionPrefix(topic, 0))
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, o := range objs {
		if !ref[tiered.KeyPrefixOf(o.Key)] {
			out = append(out, o.Key)
		}
	}
	return out
}

func TestTieringUploadDeleteAndRemoteRead(t *testing.T) {
	c := testcluster.New(t, tieredOpts())
	ctx := testCtx(t, 120*time.Second)
	c.CreateTopic(ctx, "tier", 1, 3, 2)
	acked := produceN(t, ctx, c, "tier", 0, 400)

	st := c.Partition(ctx, "tier", 0)
	c.WaitFor(30*time.Second, "most data tiered and local copies deleted on every replica", func() bool {
		if remoteEnd(c.RemoteSegments("tier", 0)) < 300 {
			return false
		}
		for _, id := range st.Replicas {
			if p := partitionOn(c, id, "tier"); p == nil || p.Log().LocalStartOffset() < 250 {
				return false
			}
		}
		return true
	})
	assertNoUntieredDeletes(t, c, ctx, "tier")
	cur := c.Partition(ctx, "tier", 0).Leader // leadership may have moved under heavy load
	if end := remoteEnd(c.RemoteSegments("tier", 0)); end >= partitionOn(c, cur, "tier").Log().HighWatermark() {
		t.Fatalf("remote end %d is not below the high watermark", end)
	}

	// Offset 0 is no longer on any broker's disk, yet consumers read it.
	recs := readAll(t, ctx, c, "tier", 0)
	if len(recs) != 400 {
		t.Fatalf("read %d records", len(recs))
	}
	for i, r := range recs {
		if r.Offset != int64(i) || !acked[string(r.Value)] || string(r.Value[:8]) != fmt.Sprintf("v-%06d", i) {
			t.Fatalf("record %d: offset %d value %.12s", i, r.Offset, r.Value)
		}
	}
	// Metrics are summed over brokers: under heavy load (-race) a leader can
	// miss its 2s test session timeout and leadership moves.
	sum := func(get func(m *metrics.Broker) float64) float64 {
		total := 0.0
		for _, n := range c.Brokers {
			total += get(n.Metrics)
		}
		return total
	}
	if sum(func(m *metrics.Broker) float64 {
		return testutil.ToFloat64(m.FetchBytes.WithLabelValues("tier", metrics.SourceRemote, metrics.KindConsumer))
	}) == 0 {
		t.Fatal("no bytes served from object storage")
	}
	if sum(func(m *metrics.Broker) float64 {
		return testutil.ToFloat64(m.TieredUploads.WithLabelValues(metrics.ResultSuccess))
	}) == 0 {
		t.Fatal("upload metric not counted")
	}
	// A second full read is served from the chunk cache.
	readAll(t, ctx, c, "tier", 0)
	if sum(func(m *metrics.Broker) float64 { return testutil.ToFloat64(m.RemoteCacheHits) }) == 0 {
		t.Fatal("chunk cache never hit")
	}
}

func TestCrashBeforeCommitLeavesOrphanButLosesNothing(t *testing.T) {
	opts := tieredOpts()
	opts.ExtraControllerArgs = []string{"--orphan-grace", "6s", "--orphan-scan-interval", "300ms"}
	c := testcluster.New(t, opts)
	ctx := testCtx(t, 120*time.Second)
	c.CreateTopic(ctx, "crash", 1, 3, 2)
	st := c.Partition(ctx, "crash", 0)
	leaderIdx := c.BrokerIndex(st.Leader)

	// The leader crashes right after uploading its first segment's objects,
	// before recording it in the controller.
	_ = c.Brokers[leaderIdx].Failpoints.Enable(failpoint.TieredBeforeCommit, "1*crash")
	acked := produceN(t, ctx, c, "crash", 0, 200)
	c.WaitFor(20*time.Second, "leader crashed at the failpoint", func() bool { return c.Brokers[leaderIdx].Broker() == nil })
	// Its uploaded objects are orphans: they exist, but nothing references them.
	// (Under heavy load the failover can outlast the orphan grace period, in
	// which case cleanup already removed them; the OrphansDeleted check
	// below still proves they existed.)
	if orphans := unreferencedObjects(t, c, "crash"); len(orphans) > 0 {
		t.Logf("crash left %d orphan objects, e.g. %s", len(orphans), orphans[0])
	}
	acked2 := produceN(t, ctx, c, "crash", 200, 200)
	for k := range acked2 {
		acked[k] = true
	}
	c.WaitFor(30*time.Second, "new leader tiers the same range", func() bool {
		return remoteEnd(c.RemoteSegments("crash", 0)) >= 200
	})
	c.StartBroker(leaderIdx)
	c.WaitFor(30*time.Second, "crashed broker rejoins", func() bool { return len(c.Partition(ctx, "crash", 0).Isr) == 3 })

	// Orphan cleanup removes every unreferenced object after the grace period.
	c.WaitFor(20*time.Second, "orphans cleaned", func() bool { return len(unreferencedObjects(t, c, "crash")) == 0 })
	deleted := 0.0
	for _, n := range c.Controllers {
		deleted += testutil.ToFloat64(n.Metrics.OrphansDeleted)
	}
	if deleted == 0 {
		t.Fatal("orphan cleanup deleted nothing, but the crash must have left an orphan")
	}
	assertNoUntieredDeletes(t, c, ctx, "crash")
	assertAllAckedPresent(t, acked, readAll(t, ctx, c, "crash", 0))
}

func TestCrashBeforeLocalDelete(t *testing.T) {
	c := testcluster.New(t, tieredOpts())
	ctx := testCtx(t, 120*time.Second)
	c.CreateTopic(ctx, "del", 1, 3, 2)
	st := c.Partition(ctx, "del", 0)
	var followerID int32
	for _, r := range st.Replicas {
		if r != st.Leader {
			followerID = r
			break
		}
	}
	fIdx := c.BrokerIndex(followerID)
	_ = c.Brokers[fIdx].Failpoints.Enable(failpoint.TieredBeforeLocalDelete, "1*crash")
	acked := produceN(t, ctx, c, "del", 0, 300)
	c.WaitFor(30*time.Second, "follower crashed right before deleting a tiered segment", func() bool {
		return c.Brokers[fIdx].Broker() == nil
	})
	// At the moment of the crash nothing was deleted that was not tiered.
	assertNoUntieredDeletes(t, c, ctx, "del")

	c.StartBroker(fIdx)
	c.WaitFor(30*time.Second, "restarted follower deletes its tiered segments", func() bool {
		p := partitionOn(c, followerID, "del")
		return p != nil && p.Log().LocalStartOffset() > 100
	})
	assertNoUntieredDeletes(t, c, ctx, "del")
	waitReplicasIdentical(t, c, ctx, "del", 0)
	assertAllAckedPresent(t, acked, readAll(t, ctx, c, "del", 0))
}

func TestBrokerReplacementCopiesOnlyLocalData(t *testing.T) {
	c := testcluster.New(t, testcluster.Options{SegmentBytes: 4096, LocalRetention: time.Millisecond})
	ctx := testCtx(t, 150*time.Second)
	c.CreateTopic(ctx, "rep", 1, 3, 2)
	acked := produceN(t, ctx, c, "rep", 0, 1500)
	st := c.Partition(ctx, "rep", 0)
	leader := partitionOn(c, st.Leader, "rep")
	c.WaitFor(30*time.Second, "history tiered", func() bool {
		return leader.Log().LocalStartOffset() >= 1400 // only the last ~100 records are still local
	})
	var victim int32
	for _, r := range st.Replicas {
		if r != st.Leader {
			victim = r
			break
		}
	}
	vIdx := c.BrokerIndex(victim)

	// Replace the broker: stop it, wipe its disk, start it with the same id.
	c.StopBroker(vIdx)
	c.WipeBroker(vIdx)
	c.StartBroker(vIdx)
	leaderLEO := leader.Log().LogEndOffset()
	c.WaitFor(30*time.Second, "replacement caught up and back in the ISR", func() bool {
		p := partitionOn(c, victim, "rep")
		return p != nil && p.Log().LogEndOffset() >= leaderLEO && len(c.Partition(ctx, "rep", 0).Isr) == 3
	})
	p := partitionOn(c, victim, "rep")
	copied := testutil.ToFloat64(c.Brokers[vIdx].Metrics.ReplicaFetchedBytes.WithLabelValues("rep", "0"))
	var total int64
	for _, s := range c.RemoteSegments("rep", 0) {
		total += s.SizeBytes
	}
	for _, s := range leader.Log().Segments() {
		total += s.Size
	}
	t.Logf("replacement copied %.0f bytes of a %d-byte log; its log starts at %d (leader local start %d)",
		copied, total, p.Log().LocalStartOffset(), leader.Log().LocalStartOffset())
	if p.Log().LocalStartOffset() < 1400 {
		t.Fatalf("replacement started at offset %d: it copied tiered history", p.Log().LocalStartOffset())
	}
	if copied <= 0 || copied > 0.15*float64(total) {
		t.Fatalf("replacement copied %.0f of %d bytes; expected only the recent local data", copied, total)
	}

	// The replaced broker is a full replica: make it the leader and read
	// everything (tiered history from object storage, the rest locally).
	for _, r := range st.Replicas {
		if r != victim {
			c.KillBroker(c.BrokerIndex(r))
			break
		}
	}
	c.WaitFor(20*time.Second, "new leader", func() bool {
		l := c.Partition(ctx, "rep", 0).Leader
		return l >= 0 && c.BrokerByID(l) != nil && c.BrokerByID(l).Broker() != nil
	})
	assertAllAckedPresent(t, acked, readAll(t, ctx, c, "rep", 0))
}

func TestRemoteRetention(t *testing.T) {
	opts := tieredOpts()
	opts.ExtraControllerArgs = []string{"--retention-interval", "300ms"}
	c := testcluster.New(t, opts)
	ctx := testCtx(t, 120*time.Second)
	c.CreateTopicWithConfig(ctx, "ret", 1, 3, &pb.TopicConfig{MinInsyncReplicas: 2, RetentionBytes: 8000})
	produceN(t, ctx, c, "ret", 0, 400)

	c.WaitFor(30*time.Second, "retention trims object storage", func() bool {
		var live int64
		for _, s := range c.RemoteSegments("ret", 0) {
			if s.State == pb.RemoteSegmentState_COMMITTED {
				live += s.SizeBytes
			}
		}
		return c.Partition(ctx, "ret", 0).LogStartOffset > 200 && live <= 8000
	})
	start := c.Partition(ctx, "ret", 0).LogStartOffset

	// Deleted objects are really gone.
	c.WaitFor(10*time.Second, "objects of removed segments deleted", func() bool {
		objs, _ := c.Store().List(ctx, tiered.PartitionPrefix("ret", 0))
		return len(objs) == 2*len(c.RemoteSegments("ret", 0))
	})
	// Brokers drop local copies below the new log start.
	st := c.Partition(ctx, "ret", 0)
	c.WaitFor(10*time.Second, "local copies below log start dropped", func() bool {
		for _, id := range st.Replicas {
			if p := partitionOn(c, id, "ret"); p == nil || p.Log().LocalStartOffset() < start {
				return false
			}
		}
		return true
	})

	// Offset 0 is gone; reading starts at the new log start.
	leaderAddr := c.BrokerByID(st.Leader).Cfg.ListenAddr
	bc, _ := c.Pool().Broker(leaderAddr)
	f, err := bc.Fetch(ctx, &pb.FetchRequest{Topic: "ret", Partition: 0, Offset: 0, ReplicaId: -1, CurrentLeaderEpoch: -1})
	if err != nil || client.CodeOf(client.FromProto(f.Error)) != pb.ErrorCode_OFFSET_OUT_OF_RANGE {
		t.Fatalf("fetch of a retained-away offset: %v %v", f.GetError(), err)
	}
	// Brokers learn the new log start through metadata (within a heartbeat or so).
	var lo *pb.ListOffsetsResponse
	c.WaitFor(10*time.Second, "leader reports the new earliest offset", func() bool {
		lo, _ = bc.ListOffsets(ctx, &pb.ListOffsetsRequest{Topic: "ret", Partition: 0, Spec: pb.OffsetSpec_EARLIEST, CurrentLeaderEpoch: -1})
		return lo != nil && lo.Offset >= start
	})
	f, _ = bc.Fetch(ctx, &pb.FetchRequest{Topic: "ret", Partition: 0, Offset: lo.Offset, ReplicaId: -1, CurrentLeaderEpoch: -1})
	if f.Error != nil || len(f.Records) == 0 {
		t.Fatalf("fetch at the earliest offset: %v", f.Error)
	}
	bs, _ := storage.SplitBatches(f.Records)
	if bs[0].BaseOffset() > lo.Offset {
		t.Fatalf("first batch %d after earliest %d", bs[0].BaseOffset(), lo.Offset)
	}
}

// TestTieringSurvivesFailoverWithDifferentSegmentBoundaries gives every
// broker a different segment.bytes, so replicas roll their local segments at
// different offsets even though their logs are byte-identical. The leader
// crashes mid-upload (leaving an orphan) after it has already committed
// several segments, and the new leader - with a different segment.bytes -
// keeps tiering past where the old leader left off. Remote coverage must
// stay gap-free (overlap is fine, and this test checks it actually happens),
// orphaned and duplicate objects must be cleaned up, and every record must
// still be readable from offset 0.
func TestTieringSurvivesFailoverWithDifferentSegmentBoundaries(t *testing.T) {
	opts := testcluster.Options{LocalRetention: time.Millisecond}
	opts.ExtraControllerArgs = []string{"--orphan-grace", "6s", "--orphan-scan-interval", "300ms"}
	c := testcluster.New(t, opts)
	ctx := testCtx(t, 150*time.Second)

	// Give every broker a different segment.bytes before any topic exists.
	// produceN batches 10 records of ~200 bytes each per request, which
	// encodes to a 2016-byte batch; a segment holds a whole number of
	// batches (segment.bytes only triggers a roll before the batch that
	// would not fit). These three sizes hold 4, 9 and 25 whole batches
	// respectively (40, 90 and 250 records per segment) - pairwise coprime
	// batch counts, so segment boundaries only coincide once every
	// 4*9*25 = 900 batches (9000 records), far beyond what this test
	// produces, and whichever follower becomes the new leader, its segment
	// boundaries should fall strictly inside the crashed leader's
	// already-committed range rather than lining up with it.
	sizes := []int64{9001, 19003, 51007}
	for i := range c.Brokers {
		c.StopBroker(i)
		c.Brokers[i].Cfg.SegmentBytes = sizes[i%len(sizes)]
		c.StartBroker(i)
	}
	c.WaitFor(15*time.Second, "brokers re-registered with their new segment.bytes", func() bool {
		alive := 0
		for _, b := range c.Metadata(ctx).Brokers {
			if !b.Fenced {
				alive++
			}
		}
		return alive == len(c.Brokers)
	})

	c.CreateTopic(ctx, "bounds", 1, 3, 2)
	st := c.Partition(ctx, "bounds", 0)
	leaderIdx := c.BrokerIndex(st.Leader)

	// The old leader commits several segments normally first, so there is a
	// real committed baseline before anything crashes.
	acked := produceN(t, ctx, c, "bounds", 0, 300)
	c.WaitFor(30*time.Second, "old leader tiers an initial baseline", func() bool {
		return remoteEnd(c.RemoteSegments("bounds", 0)) >= 200
	})

	// It then crashes right after uploading a later segment's objects, before
	// recording the upload in the controller: a real orphan.
	_ = c.Brokers[leaderIdx].Failpoints.Enable(failpoint.TieredBeforeCommit, "1*crash")
	acked2 := produceN(t, ctx, c, "bounds", 300, 300)
	for k := range acked2 {
		acked[k] = true
	}
	c.WaitFor(20*time.Second, "leader crashed at the failpoint", func() bool {
		return c.Brokers[leaderIdx].Broker() == nil
	})

	// The new leader - with a different segment.bytes than the crashed one -
	// keeps tiering past where the old leader left off.
	acked3 := produceN(t, ctx, c, "bounds", 600, 300)
	for k := range acked3 {
		acked[k] = true
	}
	c.WaitFor(30*time.Second, "new leader extends remote coverage", func() bool {
		return remoteEnd(c.RemoteSegments("bounds", 0)) >= 700
	})

	c.StartBroker(leaderIdx)
	c.WaitFor(30*time.Second, "crashed broker rejoins", func() bool {
		return len(c.Partition(ctx, "bounds", 0).Isr) == 3
	})
	c.WaitFor(20*time.Second, "orphans cleaned", func() bool {
		return len(unreferencedObjects(t, c, "bounds")) == 0
	})

	segs := c.RemoteSegments("bounds", 0)
	assertRemoteCoverageContiguous(t, segs)
	if !hasOverlappingRemoteSegments(segs) {
		t.Fatal("remote coverage never overlapped: the test did not exercise the overlap-tolerant commit path")
	}
	assertNoUntieredDeletes(t, c, ctx, "bounds")
	waitReplicasIdentical(t, c, ctx, "bounds", 0)

	// The leader crash can make the producer retry a batch it already got an
	// ack for (acks=all is at-least-once: duplicates are allowed, offsets are
	// not), so this checks every record is a genuinely acked one at a
	// sequential, gap-free offset, not that there are exactly 900 of them.
	recs := readAll(t, ctx, c, "bounds", 0)
	assertAllAckedPresent(t, acked, recs)
	if len(recs) < 900 {
		t.Fatalf("read %d records, want at least 900", len(recs))
	}
	for i, r := range recs {
		if r.Offset != int64(i) {
			t.Fatalf("record %d has offset %d: offsets must be sequential with no gaps", i, r.Offset)
		}
		if !acked[string(r.Value)] {
			t.Fatalf("record at offset %d has unexpected value %.12s", r.Offset, r.Value)
		}
	}
}
