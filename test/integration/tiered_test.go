package integration

import (
	"context"
	"fmt"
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
	if n == nil || n.B == nil {
		return nil
	}
	return n.B.Partition(broker.TP{Topic: topic, Partition: 0})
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
	c.WaitFor(20*time.Second, "leader crashed at the failpoint", func() bool { return c.Brokers[leaderIdx].B == nil })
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
		return c.Brokers[fIdx].B == nil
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
		return l >= 0 && c.BrokerByID(l).B != nil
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
