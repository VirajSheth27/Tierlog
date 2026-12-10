package integration

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"tierlog/client/consumer"
	"tierlog/client/producer"
	pb "tierlog/gen/tierlog/v1"
	"tierlog/internal/broker"
	"tierlog/internal/failpoint"
	"tierlog/internal/storage"
	"tierlog/internal/testcluster"
)

// readAll consumes a partition from offset 0 up to its high watermark.
func readAll(t *testing.T, ctx context.Context, c *testcluster.Cluster, topic string, part int32) []consumer.Record {
	t.Helper()
	cons, err := consumer.New(ctx, consumer.Config{Bootstrap: c.Bootstrap(), MaxWait: 50 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer cons.Close()
	tp := consumer.TopicPartition{Topic: topic, Partition: part}
	cons.Assign(tp)
	cons.Seek(tp, 0)
	hw, err := cons.ListOffset(ctx, tp, pb.OffsetSpec_LATEST, 0)
	if err != nil {
		t.Fatal(err)
	}
	var out []consumer.Record
	for {
		if pos, _ := cons.Position(tp); pos >= hw {
			return out
		}
		recs, err := cons.Poll(ctx)
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, recs...)
	}
}

// ackTracker runs an acks=all producer in the background and remembers every
// acknowledged value.
type ackTracker struct {
	mu    sync.Mutex
	acked map[string]bool
	stop  chan struct{}
	done  chan struct{}
	errs  int
}

func startProducing(t *testing.T, ctx context.Context, c *testcluster.Cluster, topic string) *ackTracker {
	t.Helper()
	p, err := producer.New(ctx, producer.Config{Bootstrap: c.Bootstrap(), Acks: producer.AcksAll,
		RequestTimeout: 2 * time.Second, DeliveryTimeout: 20 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	a := &ackTracker{acked: map[string]bool{}, stop: make(chan struct{}), done: make(chan struct{})}
	go func() {
		defer close(a.done)
		defer p.Close()
		for i := 0; ; i++ {
			select {
			case <-a.stop:
				return
			default:
			}
			v := fmt.Sprintf("seq-%d", i)
			if _, err := p.Send(ctx, producer.Record{Topic: topic, Partition: 0, Value: []byte(v)}); err != nil {
				a.mu.Lock()
				a.errs++
				a.mu.Unlock()
				continue
			}
			a.mu.Lock()
			a.acked[v] = true
			a.mu.Unlock()
		}
	}()
	return a
}

func (a *ackTracker) count() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return len(a.acked)
}

func (a *ackTracker) finish() map[string]bool {
	close(a.stop)
	<-a.done
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.acked
}

func assertAllAckedPresent(t *testing.T, acked map[string]bool, recs []consumer.Record) {
	t.Helper()
	present := map[string]bool{}
	for _, r := range recs {
		present[string(r.Value)] = true
	}
	missing := 0
	for v := range acked {
		if !present[v] {
			missing++
			if missing <= 5 {
				t.Errorf("acknowledged record %s is missing", v)
			}
		}
	}
	if missing > 0 {
		t.Fatalf("%d of %d acknowledged records lost", missing, len(acked))
	}
}

func TestLeaderKillFailoverNoAckedLoss(t *testing.T) {
	c := testcluster.New(t, testcluster.Options{})
	ctx := testCtx(t, 120*time.Second)
	c.CreateTopic(ctx, "fo", 1, 3, 2)
	before := c.Partition(ctx, "fo", 0)

	prod := startProducing(t, ctx, c, "fo")
	c.WaitFor(20*time.Second, "100 acks before the crash", func() bool { return prod.count() >= 100 })

	oldIdx := c.BrokerIndex(before.Leader)
	c.KillBroker(oldIdx)
	var after *pb.PartitionState
	c.WaitFor(20*time.Second, "new leader elected", func() bool {
		after = c.Partition(ctx, "fo", 0)
		return after.Leader >= 0 && after.Leader != before.Leader
	})
	if after.LeaderEpoch <= before.LeaderEpoch {
		t.Fatalf("leader epoch not bumped: %d -> %d", before.LeaderEpoch, after.LeaderEpoch)
	}
	inISR := false
	for _, id := range before.Isr {
		inISR = inISR || id == after.Leader
	}
	if !inISR {
		t.Fatalf("new leader %d was not in the ISR %v", after.Leader, before.Isr)
	}

	n := prod.count()
	c.WaitFor(30*time.Second, "producer continues on the new leader", func() bool { return prod.count() >= n+100 })

	// The old leader comes back as a follower and converges.
	c.StartBroker(oldIdx)
	c.WaitFor(30*time.Second, "old leader rejoins the ISR", func() bool {
		return len(c.Partition(ctx, "fo", 0).Isr) == 3
	})
	acked := prod.finish()
	waitReplicasIdentical(t, c, ctx, "fo", 0)
	assertAllAckedPresent(t, acked, readAll(t, ctx, c, "fo", 0))
	t.Logf("acked %d records across the failover", len(acked))
}

// TestAcksOneLosesUnreplicatedDataOnLeaderCrash demonstrates that acks=1
// does not survive a leader crash: replication.drop-fetch keeps every
// follower from ever fetching a batch of acks=1 writes, the leader process
// is then killed outright (not just isolated), and once it rejoins as a
// follower of the new leader those writes are truncated away, while writes
// made before the failpoint was armed (which did replicate) survive.
func TestAcksOneLosesUnreplicatedDataOnLeaderCrash(t *testing.T) {
	c := testcluster.New(t, testcluster.Options{ReplicaLagTimeMax: 10 * time.Second})
	ctx := testCtx(t, 90*time.Second)
	c.CreateTopic(ctx, "ack1", 1, 3, 2)
	before := c.Partition(ctx, "ack1", 0)
	old := c.BrokerByID(before.Leader)
	oldIdx := c.BrokerIndex(before.Leader)

	p, err := producer.New(ctx, producer.Config{Bootstrap: c.Bootstrap(), Acks: producer.AcksLeader, DeliveryTimeout: 10 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	send := func(tag string, n int) map[string]bool {
		acked := map[string]bool{}
		for i := 0; i < n; i++ {
			v := fmt.Sprintf("%s-%d", tag, i)
			if _, err := p.Send(ctx, producer.Record{Topic: "ack1", Partition: 0, Value: []byte(v)}); err != nil {
				t.Fatalf("acks=1 send %s: %v", v, err)
			}
			acked[v] = true
		}
		return acked
	}

	// These replicate normally before anything is isolated, and must survive.
	survivors := send("before", 20)
	waitReplicasIdentical(t, c, ctx, "ack1", 0)

	// Stop followers from fetching, and wait out their fetch long-poll so
	// every subsequent fetch attempt actually hits the armed failpoint
	// instead of one already in flight.
	_ = old.Failpoints.Enable(failpoint.ReplicationDropFetch, "error")
	time.Sleep(800 * time.Millisecond)

	// These are acknowledged by the leader alone and never reach a follower.
	doomed := send("doomed", 20)

	c.KillBroker(oldIdx)
	var after *pb.PartitionState
	c.WaitFor(20*time.Second, "new leader elected", func() bool {
		after = c.Partition(ctx, "ack1", 0)
		return after.Leader >= 0 && after.Leader != before.Leader
	})
	if after.LeaderEpoch <= before.LeaderEpoch {
		t.Fatalf("leader epoch not bumped: %d -> %d", before.LeaderEpoch, after.LeaderEpoch)
	}

	// The old leader comes back as a follower and drops its divergent records.
	c.StartBroker(oldIdx)
	c.WaitFor(30*time.Second, "old leader rejoins the ISR", func() bool {
		return len(c.Partition(ctx, "ack1", 0).Isr) == 3
	})
	waitReplicasIdentical(t, c, ctx, "ack1", 0)

	recs := readAll(t, ctx, c, "ack1", 0)
	present := map[string]bool{}
	for _, r := range recs {
		present[string(r.Value)] = true
	}
	for v := range survivors {
		if !present[v] {
			t.Errorf("pre-arm acks=1 record %s was lost but had fully replicated", v)
		}
	}
	lost := 0
	for v := range doomed {
		if present[v] {
			t.Errorf("acks=1 record %s survived but was never replicated before the leader crashed", v)
		} else {
			lost++
		}
	}
	t.Logf("%d of %d unreplicated acks=1 records were lost, as expected", lost, len(doomed))
}

func rawProduce(t *testing.T, ctx context.Context, c *testcluster.Cluster, addr string, epoch, acks int32, value string) *pb.ProduceResponse {
	t.Helper()
	bc, err := c.Pool().Broker(addr)
	if err != nil {
		t.Fatal(err)
	}
	batch, _ := storage.EncodeBatch([]storage.Record{{Value: []byte(value)}})
	resp, err := bc.Produce(ctx, &pb.ProduceRequest{Topic: "iso", Partition: 0, LeaderEpoch: epoch, Acks: acks, TimeoutMs: 1000, Records: batch})
	if err != nil {
		t.Fatal(err)
	}
	return resp
}

// TestIsolatedLeaderCannotAckAndIsTruncated cuts the leader off from the
// controller and from its followers while clients can still reach it.
func TestIsolatedLeaderCannotAckAndIsTruncated(t *testing.T) {
	c := testcluster.New(t, testcluster.Options{})
	ctx := testCtx(t, 120*time.Second)
	c.CreateTopic(ctx, "iso", 1, 3, 2)
	before := c.Partition(ctx, "iso", 0)
	old := c.BrokerByID(before.Leader)
	oldAddr := old.Cfg.ListenAddr

	acked := map[string]bool{}
	p, err := producer.New(ctx, producer.Config{Bootstrap: c.Bootstrap(), Acks: producer.AcksAll, DeliveryTimeout: 30 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	for i := 0; i < 20; i++ {
		v := fmt.Sprintf("before-%d", i)
		if _, err := p.Send(ctx, producer.Record{Topic: "iso", Partition: 0, Value: []byte(v)}); err != nil {
			t.Fatal(err)
		}
		acked[v] = true
	}
	waitReplicasIdentical(t, c, ctx, "iso", 0)

	// Network partition: the leader loses the controller and its followers.
	_ = old.Failpoints.Enable(failpoint.BrokerDropControllerRPC, "error")
	_ = old.Failpoints.Enable(failpoint.ReplicationDropFetch, "error")
	time.Sleep(800 * time.Millisecond) // in-flight follower long polls drain

	// acks=all to the isolated leader must never be acknowledged.
	for i := 0; i < 3; i++ {
		r := rawProduce(t, ctx, c, oldAddr, before.LeaderEpoch, -1, fmt.Sprintf("doomed-all-%d", i))
		if r.Error == nil {
			t.Fatalf("isolated leader acknowledged an acks=all write at offset %d", r.BaseOffset)
		}
	}
	// acks=1 is accepted locally (that is what acks=1 means) but will be lost.
	if r := rawProduce(t, ctx, c, oldAddr, before.LeaderEpoch, 1, "doomed-1"); r.Error != nil {
		t.Logf("acks=1 to isolated leader: %v", r.Error)
	}

	var after *pb.PartitionState
	c.WaitFor(20*time.Second, "controller fences the isolated leader and elects a new one", func() bool {
		after = c.Partition(ctx, "iso", 0)
		return after.Leader >= 0 && after.Leader != before.Leader
	})
	if after.LeaderEpoch <= before.LeaderEpoch {
		t.Fatal("epoch not bumped")
	}
	// After its session timeout the old leader fences itself.
	c.WaitFor(10*time.Second, "old leader self-fences", func() bool {
		r := rawProduce(t, ctx, c, oldAddr, -1, 1, "after-self-fence")
		return r.Error.GetCode() == pb.ErrorCode_NOT_LEADER
	})
	// The new leader rejects the old epoch.
	newAddr := c.BrokerByID(after.Leader).Cfg.ListenAddr
	if r := rawProduce(t, ctx, c, newAddr, before.LeaderEpoch, 1, "stale"); r.Error.GetCode() != pb.ErrorCode_FENCED_LEADER_EPOCH {
		t.Fatalf("new leader accepted the old epoch: %v", r.Error)
	}
	for i := 0; i < 20; i++ {
		v := fmt.Sprintf("after-%d", i)
		if _, err := p.Send(ctx, producer.Record{Topic: "iso", Partition: 0, Value: []byte(v)}); err != nil {
			t.Fatalf("produce to new leader: %v", err)
		}
		acked[v] = true
	}

	// Heal: the old leader re-registers, becomes a follower and drops its
	// divergent records.
	old.Failpoints.DisableAll()
	c.WaitFor(30*time.Second, "old leader back in the ISR", func() bool {
		return len(c.Partition(ctx, "iso", 0).Isr) == 3
	})
	waitReplicasIdentical(t, c, ctx, "iso", 0)
	recs := readAll(t, ctx, c, "iso", 0)
	assertAllAckedPresent(t, acked, recs)
	for _, r := range recs {
		if strings.HasPrefix(string(r.Value), "doomed") || string(r.Value) == "after-self-fence" {
			t.Fatalf("unacknowledged write from the isolated leader survived: %q at offset %d", r.Value, r.Offset)
		}
	}
	if pp := old.Broker().Partition(broker.TP{Topic: "iso", Partition: 0}); pp.IsLeader() {
		t.Fatal("old leader still thinks it leads")
	}
}

// TestLeadersOnlyFromISR walks a partition through failures where an alive
// but out-of-sync replica must never be elected.
func TestLeadersOnlyFromISR(t *testing.T) {
	c := testcluster.New(t, testcluster.Options{})
	ctx := testCtx(t, 150*time.Second)
	c.CreateTopic(ctx, "only", 1, 3, 2)
	st := c.Partition(ctx, "only", 0)
	L := st.Leader
	var F1, F2 int32
	for _, r := range st.Replicas {
		if r != L {
			if F1 == 0 {
				F1 = r
			} else {
				F2 = r
			}
		}
	}
	idx := c.BrokerIndex
	p, err := producer.New(ctx, producer.Config{Bootstrap: c.Bootstrap(), Acks: producer.AcksAll, DeliveryTimeout: 30 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	acked := map[string]bool{}
	send := func(tag string, n int) {
		for i := 0; i < n; i++ {
			v := fmt.Sprintf("%s-%d", tag, i)
			if _, err := p.Send(ctx, producer.Record{Topic: "only", Partition: 0, Value: []byte(v)}); err != nil {
				t.Fatalf("send %s: %v", v, err)
			}
			acked[v] = true
		}
	}
	send("a", 10)

	// F2 dies: ISR = {L, F1}.
	c.KillBroker(idx(F2))
	c.WaitFor(20*time.Second, "F2 out of ISR", func() bool { return len(c.Partition(ctx, "only", 0).Isr) == 2 })
	send("b", 10)

	// L dies: F1 (in ISR) must win.
	c.KillBroker(idx(L))
	c.WaitFor(20*time.Second, "F1 elected", func() bool { return c.Partition(ctx, "only", 0).Leader == F1 })

	// F1 dies too: no live ISR member -> offline.
	c.KillBroker(idx(F1))
	c.WaitFor(20*time.Second, "partition offline", func() bool { return c.Partition(ctx, "only", 0).Leader == -1 })
	if isr := c.Partition(ctx, "only", 0).Isr; len(isr) != 1 || isr[0] != F1 {
		t.Fatalf("offline ISR should be [%d], got %v", F1, isr)
	}

	// Out-of-sync replicas come back: the partition must stay offline.
	c.StartBroker(idx(F2))
	c.StartBroker(idx(L))
	c.WaitFor(15*time.Second, "F2 and L registered", func() bool {
		alive := 0
		for _, b := range c.Metadata(ctx).Brokers {
			if !b.Fenced {
				alive++
			}
		}
		return alive == 2
	})
	time.Sleep(3 * time.Second)
	if l := c.Partition(ctx, "only", 0).Leader; l != -1 {
		t.Fatalf("unclean election: out-of-sync broker %d became leader", l)
	}

	// The last ISR member returns and is elected; the others catch up from it.
	c.StartBroker(idx(F1))
	c.WaitFor(20*time.Second, "F1 re-elected", func() bool { return c.Partition(ctx, "only", 0).Leader == F1 })
	c.WaitFor(30*time.Second, "ISR back to 3", func() bool { return len(c.Partition(ctx, "only", 0).Isr) == 3 })
	send("c", 10)
	waitReplicasIdentical(t, c, ctx, "only", 0)
	assertAllAckedPresent(t, acked, readAll(t, ctx, c, "only", 0))
}
