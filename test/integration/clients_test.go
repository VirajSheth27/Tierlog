package integration

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"tierlog/client"
	"tierlog/client/consumer"
	"tierlog/client/producer"
	pb "tierlog/gen/tierlog/v1"
	"tierlog/internal/broker"
	"tierlog/internal/storage"
	"tierlog/internal/testcluster"
)

type groupRun struct {
	c    *consumer.Consumer
	stop chan struct{}
	done chan struct{}
}

type seenSet struct {
	mu   sync.Mutex
	seen map[string]int // "partition@offset" -> times consumed
}

func (s *seenSet) add(recs []consumer.Record) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, r := range recs {
		s.seen[fmt.Sprintf("%d@%d", r.Partition, r.Offset)]++
	}
}

func (s *seenSet) distinct() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.seen)
}

func startMember(t *testing.T, ctx context.Context, c *testcluster.Cluster, group string, seen *seenSet) *groupRun {
	t.Helper()
	cons, err := consumer.New(ctx, consumer.Config{Bootstrap: c.Bootstrap(), Group: group, Topics: []string{"grp"},
		SessionTimeout: 3 * time.Second, HeartbeatInterval: 200 * time.Millisecond, AutoCommitInterval: 200 * time.Millisecond,
		MaxWait: 50 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	g := &groupRun{c: cons, stop: make(chan struct{}), done: make(chan struct{})}
	go func() {
		defer close(g.done)
		for {
			select {
			case <-g.stop:
				return
			default:
			}
			recs, err := cons.Poll(ctx)
			if err != nil && ctx.Err() != nil {
				return
			}
			seen.add(recs)
		}
	}()
	return g
}

func (g *groupRun) close(t *testing.T) {
	close(g.stop)
	<-g.done
	if err := g.c.Close(); err != nil {
		t.Logf("close: %v", err)
	}
}

func partsOf(tps []consumer.TopicPartition) map[int32]bool {
	out := map[int32]bool{}
	for _, tp := range tps {
		out[tp.Partition] = true
	}
	return out
}

func describeGroup(t *testing.T, ctx context.Context, c *testcluster.Cluster, group string) *pb.DescribeGroupResponse {
	t.Helper()
	var resp *pb.DescribeGroupResponse
	err := c.ControllerClient().Call(ctx, func(ctx context.Context, cl pb.ControllerServiceClient) (*pb.Error, string, error) {
		r, err := cl.DescribeGroup(ctx, &pb.DescribeGroupRequest{Group: group})
		if err != nil {
			return nil, "", err
		}
		resp = r
		return r.Error, r.LeaderHint, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return resp
}

func produceKeyed(t *testing.T, ctx context.Context, c *testcluster.Cluster, topic string, from, n int) {
	t.Helper()
	p, err := producer.New(ctx, producer.Config{Bootstrap: c.Bootstrap(), Acks: producer.AcksAll})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	var recs []producer.Record
	for i := from; i < from+n; i++ {
		recs = append(recs, producer.Record{Topic: topic, Partition: int32(i % 4), Value: []byte(fmt.Sprint(i))})
	}
	if _, err := p.SendBatch(ctx, recs); err != nil {
		t.Fatal(err)
	}
}

func TestConsumerGroupRebalanceFailoverAndCommits(t *testing.T) {
	c := testcluster.New(t, testcluster.Options{ExtraControllerArgs: []string{"--group-session-timeout", "3s"}})
	ctx := testCtx(t, 150*time.Second)
	c.CreateTopic(ctx, "grp", 4, 3, 2)
	produceKeyed(t, ctx, c, "grp", 0, 400)

	seen := &seenSet{seen: map[string]int{}}
	m1 := startMember(t, ctx, c, "g", seen)
	c.WaitFor(20*time.Second, "first member owns all 4 partitions", func() bool { return len(m1.c.Assignment()) == 4 })

	// A second member joins: the group rebalances to 2 + 2, disjoint.
	m2 := startMember(t, ctx, c, "g", seen)
	c.WaitFor(20*time.Second, "rebalanced to two members", func() bool {
		a1, a2 := partsOf(m1.c.Assignment()), partsOf(m2.c.Assignment())
		if len(a1) != 2 || len(a2) != 2 || m1.c.Generation() != m2.c.Generation() {
			return false
		}
		for p := range a1 {
			if a2[p] {
				return false
			}
		}
		return true
	})
	c.WaitFor(30*time.Second, "all 400 records consumed", func() bool { return seen.distinct() == 400 })
	genBefore := m1.c.Generation()

	// Controller leader failover: membership is rebuilt by re-joining, the
	// generation keeps increasing (it is in Raft) and commits keep working.
	c.StopController(c.LeaderController())
	c.WaitForControllerLeader(20 * time.Second)
	produceKeyed(t, ctx, c, "grp", 400, 100)
	c.WaitFor(40*time.Second, "500 records consumed after controller failover", func() bool { return seen.distinct() == 500 })
	c.WaitFor(30*time.Second, "members re-joined with a newer generation", func() bool {
		return m1.c.Generation() > genBefore && m1.c.Generation() == m2.c.Generation()
	})
	c.WaitFor(30*time.Second, "everything committed", func() bool {
		d := describeGroup(t, ctx, c, "g")
		if len(d.Committed) != 4 {
			return false
		}
		for _, o := range d.Committed {
			if o.Offset != 125 {
				return false
			}
		}
		return true
	})
	if d := describeGroup(t, ctx, c, "g"); len(d.Members) != 2 {
		t.Fatalf("group has %d members", len(d.Members))
	}
	m1.close(t)
	m2.close(t)

	// A new member resumes from the committed offsets: nothing is re-read.
	seen3 := &seenSet{seen: map[string]int{}}
	m3 := startMember(t, ctx, c, "g", seen3)
	defer m3.close(t)
	c.WaitFor(20*time.Second, "new member owns all partitions", func() bool { return len(m3.c.Assignment()) == 4 })
	time.Sleep(time.Second)
	if n := seen3.distinct(); n != 0 {
		t.Fatalf("new member re-consumed %d committed records", n)
	}
	produceKeyed(t, ctx, c, "grp", 500, 20)
	c.WaitFor(20*time.Second, "new member gets only the new records", func() bool { return seen3.distinct() == 20 })
	seen3.mu.Lock()
	for k := range seen3.seen {
		var p, off int
		fmt.Sscanf(k, "%d@%d", &p, &off)
		if off < 125 {
			t.Errorf("re-read committed offset %s", k)
		}
	}
	seen3.mu.Unlock()
}

func TestProducerAsyncBatchingOrderingAndMetrics(t *testing.T) {
	c := testcluster.New(t, testcluster.Options{})
	ctx := testCtx(t, 120*time.Second)
	c.CreateTopic(ctx, "async", 1, 3, 2)
	reg := prometheus.NewRegistry()
	p, err := producer.New(ctx, producer.Config{Bootstrap: c.Bootstrap(), Acks: producer.AcksAll,
		Linger: 20 * time.Millisecond, BatchSize: 64 << 10, Metrics: reg})
	if err != nil {
		t.Fatal(err)
	}
	const n = 3000
	offsets := make([]int64, n)
	var mu sync.Mutex
	var failed int
	send := func(from, to int) {
		for i := from; i < to; i++ {
			i := i
			p.SendAsync(producer.Record{Topic: "async", Partition: 0, Value: []byte(fmt.Sprintf("r-%05d", i))},
				func(md producer.RecordMetadata, err error) {
					mu.Lock()
					defer mu.Unlock()
					if err != nil {
						failed++
						return
					}
					offsets[i] = md.Offset
				})
		}
	}
	send(0, n/2)
	// Kill the leader in the middle of the stream: the producer must find
	// the new leader and keep order.
	st := c.Partition(ctx, "async", 0)
	c.KillBroker(c.BrokerIndex(st.Leader))
	send(n/2, n)
	if err := p.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	if failed > 0 {
		t.Fatalf("%d records failed", failed)
	}
	for i := 1; i < n; i++ {
		if offsets[i] <= offsets[i-1] {
			t.Fatalf("record %d got offset %d after record %d at %d: order broken", i, offsets[i], i-1, offsets[i-1])
		}
	}
	// Batching: far fewer batches than records on the (new) leader.
	ldr := c.Partition(ctx, "async", 0).Leader
	l := c.BrokerByID(ldr).Broker().Partition(broker.TP{Topic: "async", Partition: 0}).Log()
	data, err := l.Read(0, 64<<20, l.LogEndOffset())
	if err != nil {
		t.Fatal(err)
	}
	batches, _ := storage.SplitBatches(data)
	t.Logf("%d records arrived in %d batches", l.LogEndOffset(), len(batches))
	if len(batches) > n/10 {
		t.Fatalf("%d batches for %d records: batching is not working", len(batches), n)
	}
	pm := client.NewProducerMetrics(reg) // returns the already-registered collectors
	if got := testutil.ToFloat64(pm.RecordsSent); got != n {
		t.Fatalf("producer_records_sent_total = %v", got)
	}
	if testutil.ToFloat64(pm.Retries) == 0 {
		t.Fatal("expected retries around the leader kill")
	}
	_ = p.Close()

	// Consumer lag metric.
	creg := prometheus.NewRegistry()
	cons, err := consumer.New(ctx, consumer.Config{Bootstrap: c.Bootstrap(), MaxBytes: 1024, MaxWait: 50 * time.Millisecond, Metrics: creg})
	if err != nil {
		t.Fatal(err)
	}
	defer cons.Close()
	tp := consumer.TopicPartition{Topic: "async", Partition: 0}
	cons.Assign(tp)
	cons.Seek(tp, 0)
	if _, err := cons.Poll(ctx); err != nil {
		t.Fatal(err)
	}
	cm := client.NewConsumerMetrics(creg)
	if lag := testutil.ToFloat64(cm.Lag.WithLabelValues("async", "0")); lag <= 0 {
		t.Fatalf("lag after one small poll = %v", lag)
	}
	for {
		if pos, _ := cons.Position(tp); pos >= l.HighWatermark() {
			break
		}
		if _, err := cons.Poll(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if lag := testutil.ToFloat64(cm.Lag.WithLabelValues("async", "0")); lag != 0 {
		t.Fatalf("lag after catching up = %v", lag)
	}
}
