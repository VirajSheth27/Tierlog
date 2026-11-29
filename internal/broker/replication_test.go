package broker

import (
	"bytes"
	"strconv"
	"testing"
	"time"

	pb "tierlog/gen/tierlog/v1"
	"tierlog/internal/config"
	"tierlog/internal/failpoint"
	"tierlog/internal/metrics"
	"tierlog/internal/storage"
)

func startBrokerID(t *testing.T, id int) (*Broker, *failpoint.Registry) {
	t.Helper()
	cfg, err := config.ParseBroker([]string{
		"--id", strconv.Itoa(id), "--standalone", "--listen-addr", "127.0.0.1:0", "--data-dir", t.TempDir(),
		"--segment-bytes", "4096", "--flush-interval", "50ms",
	})
	if err != nil {
		t.Fatal(err)
	}
	fp := failpoint.New()
	b, err := New(cfg, Deps{Metrics: metrics.NewBroker(metrics.NewRegistry()), Failpoints: fp})
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(b.Stop)
	return b, fp
}

func waitUntil(t *testing.T, d time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(d)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func allBytes(t *testing.T, l *storage.Log) []byte {
	t.Helper()
	data, err := l.Read(l.LocalStartOffset(), 64<<20, l.LogEndOffset())
	if err != nil {
		t.Fatal(err)
	}
	return data
}

// TestDivergentFollowerTruncates builds the classic split: broker 1 (old
// leader, epoch 1) accepts records broker 2 never receives; broker 2 becomes
// leader in epoch 2 and writes different records at the same offsets. When
// broker 1 learns it is a follower it must drop its divergent records and end
// with exactly broker 2's log.
func TestDivergentFollowerTruncates(t *testing.T) {
	b1, fp1 := startBrokerID(t, 1)
	b2, _ := startBrokerID(t, 2)
	ctx := ctxT(t)
	brokers := []*pb.BrokerInfo{b1.Info(), b2.Info()}
	topics := []*pb.TopicInfo{{Name: "d", NumPartitions: 1, ReplicationFactor: 2, Config: &pb.TopicConfig{MinInsyncReplicas: 1}}}
	state := func(leader, epoch, pe int32, isr ...int32) []*pb.PartitionState {
		return []*pb.PartitionState{{Topic: "d", Partition: 0, Replicas: []int32{1, 2}, Leader: leader,
			LeaderEpoch: epoch, PartitionEpoch: pe, Isr: isr, RemoteLogStartOffset: -1, RemoteEndOffset: -1}}
	}
	v1 := NewSnapshot(10, brokers, topics, state(1, 1, 0, 1, 2), nil)
	_ = b1.ApplyMetadata(v1)
	_ = b2.ApplyMetadata(v1)

	c1 := rawClient(t, b1.Addr())
	c2 := rawClient(t, b2.Addr())
	produce := func(c pb.BrokerServiceClient, epoch int32, acks int32, n int, tag string) *pb.ProduceResponse {
		recs := make([]storage.Record, n)
		for i := range recs {
			recs[i] = storage.Record{Value: []byte(tag)}
		}
		batch, _ := storage.EncodeBatch(recs)
		r, err := c.Produce(ctx, &pb.ProduceRequest{Topic: "d", Partition: 0, LeaderEpoch: epoch, Acks: acks, TimeoutMs: 5000, Records: batch})
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	// Committed prefix: replicated to both (acks=all waits for broker 2).
	for i := 0; i < 5; i++ {
		if r := produce(c1, 1, -1, 1, "common"); r.Error != nil {
			t.Fatalf("acks=all: %v", r.Error)
		}
	}
	p1 := b1.Partition(TP{"d", 0})
	p2 := b2.Partition(TP{"d", 0})
	waitUntil(t, 5*time.Second, "follower caught up", func() bool { return p2.log.LogEndOffset() == 5 })

	// Broker 2 stops receiving data; broker 1 takes 3 more acks=1 records.
	_ = fp1.Enable(failpoint.ReplicationDropFetch, "error")
	// A long-poll fetch already past the failpoint would still deliver the
	// next record; let it time out (max wait 500ms) first.
	time.Sleep(replicaFetchMaxWait + 300*time.Millisecond)
	for i := 0; i < 3; i++ {
		if r := produce(c1, 1, 1, 1, "lost"); r.Error != nil {
			t.Fatal(r.Error)
		}
	}
	if p1.log.LogEndOffset() != 8 || p2.log.LogEndOffset() != 5 {
		t.Fatalf("setup: b1 LEO %d, b2 LEO %d", p1.log.LogEndOffset(), p2.log.LogEndOffset())
	}

	// Broker 2 becomes leader in epoch 2 and writes 2 different records.
	v2 := NewSnapshot(11, brokers, topics, state(2, 2, 1, 2), nil)
	_ = b2.ApplyMetadata(v2)
	if r := produce(c2, 2, 1, 2, "new-leader"); r.Error != nil || r.BaseOffset != 5 {
		t.Fatalf("produce to new leader: %+v", r)
	}
	// The old leader, not yet told, still thinks it leads epoch 1 — but a
	// client that knows epoch 2 is told its metadata is ahead, and the new
	// leader rejects writes stamped with the old epoch.
	if r := produce(c1, 2, 1, 1, "x"); r.Error.GetCode() != pb.ErrorCode_UNKNOWN_LEADER_EPOCH {
		t.Fatalf("old leader with new epoch: %v", r.Error)
	}
	if r := produce(c2, 1, 1, 1, "x"); r.Error.GetCode() != pb.ErrorCode_FENCED_LEADER_EPOCH {
		t.Fatalf("new leader with old epoch: %v", r.Error)
	}

	// Broker 1 learns about epoch 2 and must converge on broker 2's log.
	fp1.Disable(failpoint.ReplicationDropFetch)
	_ = b1.ApplyMetadata(v2)
	if r := produce(c1, -1, 1, 1, "x"); r.Error.GetCode() != pb.ErrorCode_NOT_LEADER {
		t.Fatalf("deposed leader accepted a write: %v", r.Error)
	}
	waitUntil(t, 10*time.Second, "old leader converges", func() bool {
		return p1.log.LogEndOffset() == p2.log.LogEndOffset() && bytes.Equal(allBytes(t, p1.log), allBytes(t, p2.log))
	})
	if p1.log.LogEndOffset() != 7 {
		t.Fatalf("LEO %d, want 7", p1.log.LogEndOffset())
	}
	recs := decodeAll(t, allBytes(t, p1.log))
	for i, r := range recs {
		want := "common"
		if i >= 5 {
			want = "new-leader"
		}
		if string(r.Value) != want {
			t.Fatalf("offset %d holds %q, want %q (divergent data survived)", i, r.Value, want)
		}
	}
	if e, end := p1.log.EndOffsetForEpoch(1); e != 1 || end != 5 {
		t.Fatalf("epoch 1 should end at 5 after truncation, got (%d,%d)", e, end)
	}
}

func decodeAll(t *testing.T, data []byte) []storage.Record {
	t.Helper()
	bs, err := storage.SplitBatches(data)
	if err != nil {
		t.Fatal(err)
	}
	var out []storage.Record
	for _, b := range bs {
		rs, err := b.Records()
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, rs...)
	}
	return out
}
