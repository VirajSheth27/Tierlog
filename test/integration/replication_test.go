package integration

import (
	"bytes"
	"context"
	"fmt"
	"testing"
	"time"

	"tierlog/client"
	"tierlog/client/consumer"
	"tierlog/client/producer"
	pb "tierlog/gen/tierlog/v1"
	"tierlog/internal/broker"
	"tierlog/internal/failpoint"
	"tierlog/internal/storage"
	"tierlog/internal/testcluster"
)

func replicaBytes(t *testing.T, l *storage.Log) []byte {
	t.Helper()
	data, err := l.Read(l.LocalStartOffset(), 64<<20, l.LogEndOffset())
	if err != nil {
		t.Fatal(err)
	}
	return data
}

// waitReplicasIdentical waits until every live replica of tp has the same
// LEO and byte-identical data over the range all replicas still hold
// locally (with tiering, each replica deletes old segments on its own
// schedule), and the leader's HW equals that LEO.
func waitReplicasIdentical(t *testing.T, c *testcluster.Cluster, ctx context.Context, topic string, part int32) int64 {
	t.Helper()
	st := c.Partition(ctx, topic, part)
	var leo int64
	c.WaitFor(20*time.Second, fmt.Sprintf("replicas of %s-%d identical", topic, part), func() bool {
		var logs []*storage.Log
		for _, id := range st.Replicas {
			n := c.BrokerByID(id)
			b := n.Broker()
			if b == nil {
				continue
			}
			p := b.Partition(broker.TP{Topic: topic, Partition: part})
			if p == nil {
				return false
			}
			logs = append(logs, p.Log())
		}
		common := int64(0)
		for _, l := range logs {
			if ls := l.LocalStartOffset(); ls > common {
				common = ls
			}
		}
		var ref []byte
		leo = -1
		for _, l := range logs {
			data, err := l.Read(common, 64<<20, l.LogEndOffset())
			if err != nil {
				return false // a segment was deleted under us; try again
			}
			if leo == -1 {
				ref, leo = data, l.LogEndOffset()
				continue
			}
			if l.LogEndOffset() != leo || !bytes.Equal(data, ref) {
				return false
			}
		}
		ldr := c.BrokerByID(st.Leader)
		ldrB := ldr.Broker()
		return ldrB != nil && ldrB.Partition(broker.TP{Topic: topic, Partition: part}).Log().HighWatermark() == leo
	})
	return leo
}

func TestReplicationAcksAllConsistentLogs(t *testing.T) {
	c := testcluster.New(t, testcluster.Options{})
	ctx := testCtx(t, 90*time.Second)
	c.CreateTopic(ctx, "rep", 3, 3, 2)

	p, err := producer.New(ctx, producer.Config{Bootstrap: c.Bootstrap(), Acks: producer.AcksAll})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	const n = 600
	for i := 0; i < n; i += 20 {
		var batch []producer.Record
		for j := i; j < i+20; j++ {
			batch = append(batch, producer.Record{Topic: "rep", Partition: -1, Key: []byte(fmt.Sprintf("k%d", j%17)), Value: make([]byte, 100)})
		}
		if _, err := p.SendBatch(ctx, batch); err != nil {
			t.Fatalf("acks=all batch %d: %v", i, err)
		}
	}
	var total int64
	for part := int32(0); part < 3; part++ {
		total += waitReplicasIdentical(t, c, ctx, "rep", part)
	}
	if total != n {
		t.Fatalf("replicated %d records, want %d", total, n)
	}
	// ISR stayed full the whole time.
	for part := int32(0); part < 3; part++ {
		if st := c.Partition(ctx, "rep", part); len(st.Isr) != 3 {
			t.Fatalf("partition %d ISR %v", part, st.Isr)
		}
	}
	cons, err := consumer.New(ctx, consumer.Config{Bootstrap: c.Bootstrap(), MaxWait: 50 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer cons.Close()
	tps, _ := cons.PartitionsFor(ctx, "rep")
	cons.Assign(tps...)
	got := 0
	for got < n {
		recs, err := cons.Poll(ctx)
		if err != nil {
			t.Fatal(err)
		}
		got += len(recs)
	}
}

func TestISRShrinkAndExpand(t *testing.T) {
	c := testcluster.New(t, testcluster.Options{ReplicaLagTimeMax: time.Second})
	ctx := testCtx(t, 120*time.Second)
	c.CreateTopic(ctx, "isr", 1, 3, 2)
	st := c.Partition(ctx, "isr", 0)
	var followers []int
	for _, id := range st.Replicas {
		if id != st.Leader {
			followers = append(followers, c.BrokerIndex(id))
		}
	}
	p, err := producer.New(ctx, producer.Config{Bootstrap: c.Bootstrap(), Acks: producer.AcksAll, RequestTimeout: 3 * time.Second, Retries: -1})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	send := func() error {
		_, err := p.Send(ctx, producer.Record{Topic: "isr", Partition: 0, Value: []byte("v")})
		return err
	}
	if err := send(); err != nil {
		t.Fatal(err)
	}
	isrSize := func() int { return len(c.Partition(ctx, "isr", 0).Isr) }

	// One follower down: the ISR shrinks to 2 and acks=all keeps working.
	c.KillBroker(followers[0])
	c.WaitFor(15*time.Second, "ISR shrinks to 2", func() bool { return isrSize() == 2 })
	if err := send(); err != nil {
		t.Fatalf("acks=all with ISR=2: %v", err)
	}

	// Second follower down: ISR = {leader} < min ISR 2, so acks=all is refused.
	c.KillBroker(followers[1])
	c.WaitFor(15*time.Second, "ISR shrinks to 1", func() bool { return isrSize() == 1 })
	err = send()
	if code := client.CodeOf(err); code != pb.ErrorCode_NOT_ENOUGH_REPLICAS {
		t.Fatalf("acks=all with ISR=1: got %v", err)
	}
	p1, err := producer.New(ctx, producer.Config{Bootstrap: c.Bootstrap(), Acks: producer.AcksLeader})
	if err != nil {
		t.Fatal(err)
	}
	defer p1.Close()
	for i := 0; i < 50; i++ {
		if _, err := p1.Send(ctx, producer.Record{Topic: "isr", Partition: 0, Value: []byte("acks1")}); err != nil {
			t.Fatalf("acks=1 with ISR=1: %v", err)
		}
	}

	// Followers come back, catch up and rejoin the ISR.
	c.StartBroker(followers[0])
	c.StartBroker(followers[1])
	c.WaitFor(20*time.Second, "ISR expands back to 3", func() bool { return isrSize() == 3 })
	if err := send(); err != nil {
		t.Fatalf("acks=all after recovery: %v", err)
	}
	if leo := waitReplicasIdentical(t, c, ctx, "isr", 0); leo != 53 {
		t.Fatalf("LEO %d, want 53", leo)
	}
}

func TestConsumerNeverReadsBeyondHW(t *testing.T) {
	// Long lag window so the stalled followers stay in the ISR and hold the HW.
	c := testcluster.New(t, testcluster.Options{ReplicaLagTimeMax: time.Minute})
	ctx := testCtx(t, 90*time.Second)
	c.CreateTopic(ctx, "hw", 1, 3, 2)
	st := c.Partition(ctx, "hw", 0)
	leader := c.BrokerByID(st.Leader)

	pAll, err := producer.New(ctx, producer.Config{Bootstrap: c.Bootstrap(), Acks: producer.AcksAll, RequestTimeout: 500 * time.Millisecond, Retries: -1})
	if err != nil {
		t.Fatal(err)
	}
	defer pAll.Close()
	for i := 0; i < 10; i++ {
		if _, err := pAll.Send(ctx, producer.Record{Topic: "hw", Partition: 0, Value: []byte("committed")}); err != nil {
			t.Fatal(err)
		}
	}
	waitReplicasIdentical(t, c, ctx, "hw", 0)

	// Followers can no longer fetch: writes reach the leader only.
	_ = leader.Failpoints.Enable(failpoint.ReplicationDropFetch, "error")
	time.Sleep(800 * time.Millisecond) // let in-flight long polls finish
	p1, err := producer.New(ctx, producer.Config{Bootstrap: c.Bootstrap(), Acks: producer.AcksLeader})
	if err != nil {
		t.Fatal(err)
	}
	defer p1.Close()
	for i := 0; i < 20; i++ {
		if _, err := p1.Send(ctx, producer.Record{Topic: "hw", Partition: 0, Value: []byte("uncommitted")}); err != nil {
			t.Fatal(err)
		}
	}
	// acks=all cannot be acknowledged while followers are stalled.
	_, err = pAll.Send(ctx, producer.Record{Topic: "hw", Partition: 0, Value: []byte("uncommitted")})
	if code := client.CodeOf(err); code != pb.ErrorCode_NOT_ENOUGH_REPLICAS_AFTER_APPEND {
		t.Fatalf("acks=all with stalled followers: %v", err)
	}
	lp := leader.Broker().Partition(broker.TP{Topic: "hw", Partition: 0})
	if hw, leo := lp.Log().HighWatermark(), lp.Log().LogEndOffset(); hw != 10 || leo != 31 {
		t.Fatalf("HW=%d LEO=%d, want 10/31", hw, leo)
	}

	cons, err := consumer.New(ctx, consumer.Config{Bootstrap: c.Bootstrap(), MaxWait: 50 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer cons.Close()
	tp := consumer.TopicPartition{Topic: "hw", Partition: 0}
	cons.Assign(tp)
	cons.Seek(tp, 0)
	var seen []consumer.Record
	for i := 0; i < 10; i++ {
		recs, err := cons.Poll(ctx)
		if err != nil {
			t.Fatal(err)
		}
		seen = append(seen, recs...)
	}
	if len(seen) != 10 {
		t.Fatalf("consumer saw %d records with HW=10", len(seen))
	}
	for _, r := range seen {
		if r.Offset >= 10 || string(r.Value) != "committed" {
			t.Fatalf("consumer saw offset %d (%q) beyond the high watermark", r.Offset, r.Value)
		}
	}

	// Replication resumes: the HW catches up and the rest becomes visible.
	leader.Failpoints.Disable(failpoint.ReplicationDropFetch)
	waitReplicasIdentical(t, c, ctx, "hw", 0)
	for len(seen) < 31 {
		recs, err := cons.Poll(ctx)
		if err != nil {
			t.Fatal(err)
		}
		seen = append(seen, recs...)
	}
}
