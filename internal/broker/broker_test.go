package broker

import (
	"context"
	"fmt"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"tierlog/client/consumer"
	"tierlog/client/producer"
	pb "tierlog/gen/tierlog/v1"
	"tierlog/internal/config"
	"tierlog/internal/failpoint"
	"tierlog/internal/metrics"
	"tierlog/internal/storage"
)

func standaloneConfig(t *testing.T, dir string, topics ...string) *config.Broker {
	t.Helper()
	cfg, err := config.ParseBroker([]string{
		"--id", "1", "--standalone", "--listen-addr", "127.0.0.1:0", "--data-dir", dir,
		"--segment-bytes", "4096", "--flush-interval", "50ms",
	})
	if err != nil {
		t.Fatal(err)
	}
	cfg.StandaloneTopics = topics
	return cfg
}

func startBroker(t *testing.T, cfg *config.Broker) (*Broker, *metrics.Broker) {
	t.Helper()
	m := metrics.NewBroker(metrics.NewRegistry())
	b, err := New(cfg, Deps{Metrics: m, Failpoints: failpoint.New()})
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Start(); err != nil {
		t.Fatal(err)
	}
	return b, m
}

func rawClient(t *testing.T, addr string) pb.BrokerServiceClient {
	t.Helper()
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return pb.NewBrokerServiceClient(conn)
}

func ctxT(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func TestProduceConsumeEndToEnd(t *testing.T) {
	b, m := startBroker(t, standaloneConfig(t, t.TempDir(), "orders:3"))
	defer b.Stop()
	ctx := ctxT(t)

	p, err := producer.New(ctx, producer.Config{Bootstrap: []string{b.Addr()}, Acks: producer.AcksAll})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	// Keyed records: per-key order must be preserved within the key's partition.
	const n = 300
	var recs []producer.Record
	for i := 0; i < n; i++ {
		recs = append(recs, producer.Record{Topic: "orders", Partition: -1,
			Key: []byte(fmt.Sprintf("user-%d", i%10)), Value: []byte(fmt.Sprintf("%d", i))})
	}
	for i := 0; i < n; i += 50 {
		if _, err := p.SendBatch(ctx, recs[i:i+50]); err != nil {
			t.Fatal(err)
		}
	}
	md, err := p.Send(ctx, producer.Record{Topic: "orders", Partition: 2, Value: []byte("explicit")})
	if err != nil || md.Partition != 2 {
		t.Fatalf("explicit partition: %+v %v", md, err)
	}

	c, err := consumer.New(ctx, consumer.Config{Bootstrap: []string{b.Addr()}, MaxBytes: 2048, MaxWait: 50 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	tps, _ := c.PartitionsFor(ctx, "orders")
	c.Assign(tps...)
	var got []consumer.Record
	for len(got) < n+1 {
		rs, err := c.Poll(ctx)
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, rs...)
	}
	lastByKey := map[string]int{}
	keyPartition := map[string]int32{}
	nextOffset := map[int32]int64{}
	for _, r := range got {
		if r.Offset != nextOffset[r.Partition] {
			t.Fatalf("partition %d: offset %d, want %d", r.Partition, r.Offset, nextOffset[r.Partition])
		}
		nextOffset[r.Partition]++
		if r.Key == nil {
			continue
		}
		k := string(r.Key)
		var v int
		fmt.Sscan(string(r.Value), &v)
		if prev, ok := lastByKey[k]; ok && v <= prev {
			t.Fatalf("key %s out of order: %d after %d", k, v, prev)
		}
		lastByKey[k] = v
		if pp, ok := keyPartition[k]; ok && pp != r.Partition {
			t.Fatalf("key %s in two partitions", k)
		}
		keyPartition[k] = r.Partition
	}
	if len(lastByKey) != 10 {
		t.Fatalf("saw %d keys", len(lastByKey))
	}
	if v := m.ProduceRecords.WithLabelValues("orders"); v == nil {
		t.Fatal("metrics missing")
	}
}

func TestErrorsAndEpochChecks(t *testing.T) {
	b, _ := startBroker(t, standaloneConfig(t, t.TempDir(), "t:1"))
	defer b.Stop()
	ctx := ctxT(t)
	bc := rawClient(t, b.Addr())
	batch, _ := storage.EncodeBatch([]storage.Record{{Value: []byte("v")}})

	resp, _ := bc.Produce(ctx, &pb.ProduceRequest{Topic: "nope", Partition: 0, Acks: 1, LeaderEpoch: -1, Records: batch})
	if resp.Error.GetCode() != pb.ErrorCode_UNKNOWN_TOPIC_OR_PARTITION {
		t.Fatalf("unknown topic: %v", resp.Error)
	}
	resp, _ = bc.Produce(ctx, &pb.ProduceRequest{Topic: "t", Partition: 0, Acks: 0, LeaderEpoch: -1, Records: batch})
	if resp.Error.GetCode() != pb.ErrorCode_INVALID_REQUEST {
		t.Fatalf("acks=0: %v", resp.Error)
	}
	resp, _ = bc.Produce(ctx, &pb.ProduceRequest{Topic: "t", Partition: 0, Acks: 1, LeaderEpoch: 5, Records: batch})
	if resp.Error.GetCode() != pb.ErrorCode_UNKNOWN_LEADER_EPOCH {
		t.Fatalf("newer epoch: %v", resp.Error)
	}
	bad := append([]byte(nil), batch...)
	bad[len(bad)-1] ^= 0xff
	resp, _ = bc.Produce(ctx, &pb.ProduceRequest{Topic: "t", Partition: 0, Acks: 1, LeaderEpoch: 0, Records: bad})
	if resp.Error.GetCode() != pb.ErrorCode_CORRUPT_MESSAGE {
		t.Fatalf("corrupt: %v", resp.Error)
	}
	resp, _ = bc.Produce(ctx, &pb.ProduceRequest{Topic: "t", Partition: 0, Acks: -1, LeaderEpoch: 0, Records: batch})
	if resp.Error != nil || resp.BaseOffset != 0 {
		t.Fatalf("good produce: %+v", resp)
	}
	f, _ := bc.Fetch(ctx, &pb.FetchRequest{Topic: "t", Partition: 0, Offset: 5, ReplicaId: -1, CurrentLeaderEpoch: -1})
	if f.Error.GetCode() != pb.ErrorCode_OFFSET_OUT_OF_RANGE {
		t.Fatalf("fetch beyond end: %v", f.Error)
	}
	f, _ = bc.Fetch(ctx, &pb.FetchRequest{Topic: "t", Partition: 0, Offset: 0, ReplicaId: -1, CurrentLeaderEpoch: 3})
	if f.Error.GetCode() != pb.ErrorCode_UNKNOWN_LEADER_EPOCH {
		t.Fatalf("fetch epoch: %v", f.Error)
	}
	lo, _ := bc.ListOffsets(ctx, &pb.ListOffsetsRequest{Topic: "t", Partition: 0, Spec: pb.OffsetSpec_LATEST, CurrentLeaderEpoch: -1})
	if lo.Offset != 1 || lo.HighWatermark != 1 || lo.LogEndOffset != 1 {
		t.Fatalf("list offsets: %+v", lo)
	}
}

func TestLongPollWakesOnProduce(t *testing.T) {
	b, _ := startBroker(t, standaloneConfig(t, t.TempDir(), "lp:1"))
	defer b.Stop()
	ctx := ctxT(t)
	bc := rawClient(t, b.Addr())
	done := make(chan *pb.FetchResponse)
	start := time.Now()
	go func() {
		r, _ := bc.Fetch(ctx, &pb.FetchRequest{Topic: "lp", Partition: 0, Offset: 0, ReplicaId: -1,
			CurrentLeaderEpoch: -1, MaxWaitMs: 5000})
		done <- r
	}()
	time.Sleep(100 * time.Millisecond)
	batch, _ := storage.EncodeBatch([]storage.Record{{Value: []byte("wake")}})
	if r, _ := bc.Produce(ctx, &pb.ProduceRequest{Topic: "lp", Partition: 0, Acks: 1, LeaderEpoch: -1, Records: batch}); r.Error != nil {
		t.Fatal(r.Error)
	}
	r := <-done
	if len(r.Records) == 0 {
		t.Fatalf("long poll returned no data: %+v", r)
	}
	if time.Since(start) > 3*time.Second {
		t.Fatal("long poll did not wake up promptly")
	}
	// No data: returns after roughly MaxWait.
	start = time.Now()
	r2, _ := bc.Fetch(ctx, &pb.FetchRequest{Topic: "lp", Partition: 0, Offset: 1, ReplicaId: -1, CurrentLeaderEpoch: -1, MaxWaitMs: 200})
	if len(r2.Records) != 0 || time.Since(start) < 150*time.Millisecond {
		t.Fatalf("empty long poll: %d bytes after %s", len(r2.Records), time.Since(start))
	}
}

func TestConsumerNeverSeesBeyondHW(t *testing.T) {
	// Single-replica leader: HW tracks LEO. Simulate a lagging HW by
	// installing metadata with a phantom follower in the ISR, which holds
	// the HW at its (unknown) LEO.
	dir := t.TempDir()
	b, _ := startBroker(t, standaloneConfig(t, dir, "hw:1"))
	defer b.Stop()
	ctx := ctxT(t)
	bc := rawClient(t, b.Addr())
	batch, _ := storage.EncodeBatch([]storage.Record{{Value: []byte("a")}, {Value: []byte("b")}})
	_, _ = bc.Produce(ctx, &pb.ProduceRequest{Topic: "hw", Partition: 0, Acks: 1, LeaderEpoch: -1, Records: batch})

	snap := b.Metadata()
	st2 := &pb.PartitionState{Topic: "hw", Partition: 0, Replicas: []int32{1, 2}, Leader: 1, LeaderEpoch: 1,
		PartitionEpoch: 1, Isr: []int32{1, 2}, RemoteLogStartOffset: -1, RemoteEndOffset: -1}
	if err := b.ApplyMetadata(NewSnapshot(snap.Version+1, []*pb.BrokerInfo{b.Info()}, nil, []*pb.PartitionState{st2}, nil)); err != nil {
		t.Fatal(err)
	}
	batch2, _ := storage.EncodeBatch([]storage.Record{{Value: []byte("c")}})
	r, _ := bc.Produce(ctx, &pb.ProduceRequest{Topic: "hw", Partition: 0, Acks: 1, LeaderEpoch: 1, Records: batch2})
	if r.Error != nil || r.BaseOffset != 2 {
		t.Fatalf("produce: %+v", r)
	}
	f, _ := bc.Fetch(ctx, &pb.FetchRequest{Topic: "hw", Partition: 0, Offset: 0, ReplicaId: -1, CurrentLeaderEpoch: 1})
	if f.HighWatermark != 2 || f.LogEndOffset != 3 {
		t.Fatalf("HW=%d LEO=%d", f.HighWatermark, f.LogEndOffset)
	}
	bs, _ := storage.SplitBatches(f.Records)
	for _, bb := range bs {
		if bb.LastOffset() >= f.HighWatermark {
			t.Fatalf("consumer received offset %d >= HW %d", bb.LastOffset(), f.HighWatermark)
		}
	}
	// acks=all cannot complete while the phantom follower holds the HW back.
	r, _ = bc.Produce(ctx, &pb.ProduceRequest{Topic: "hw", Partition: 0, Acks: -1, LeaderEpoch: 1, TimeoutMs: 200, Records: batch2})
	if r.Error.GetCode() != pb.ErrorCode_NOT_ENOUGH_REPLICAS_AFTER_APPEND {
		t.Fatalf("acks=all with stuck HW: %v", r.Error)
	}
	// ISR of 1 with min ISR 2 refuses acks=all up front.
	st3 := &pb.PartitionState{Topic: "hw", Partition: 0, Replicas: []int32{1, 2}, Leader: 1, LeaderEpoch: 1,
		PartitionEpoch: 2, Isr: []int32{1}, RemoteLogStartOffset: -1, RemoteEndOffset: -1}
	topics := []*pb.TopicInfo{{Name: "hw", NumPartitions: 1, ReplicationFactor: 2, Config: &pb.TopicConfig{MinInsyncReplicas: 2}}}
	_ = b.ApplyMetadata(NewSnapshot(snap.Version+2, []*pb.BrokerInfo{b.Info()}, topics, []*pb.PartitionState{st3}, nil))
	r, _ = bc.Produce(ctx, &pb.ProduceRequest{Topic: "hw", Partition: 0, Acks: -1, LeaderEpoch: 1, Records: batch2})
	if r.Error.GetCode() != pb.ErrorCode_NOT_ENOUGH_REPLICAS {
		t.Fatalf("min ISR: %v", r.Error)
	}
	// Losing leadership fails parked acks=all requests and stale epochs are fenced.
	st4 := &pb.PartitionState{Topic: "hw", Partition: 0, Replicas: []int32{1, 2}, Leader: 2, LeaderEpoch: 2,
		PartitionEpoch: 3, Isr: []int32{2}, RemoteLogStartOffset: -1, RemoteEndOffset: -1}
	_ = b.ApplyMetadata(NewSnapshot(snap.Version+3, []*pb.BrokerInfo{b.Info()}, topics, []*pb.PartitionState{st4}, nil))
	r, _ = bc.Produce(ctx, &pb.ProduceRequest{Topic: "hw", Partition: 0, Acks: 1, LeaderEpoch: 1, Records: batch2})
	if r.Error.GetCode() != pb.ErrorCode_NOT_LEADER {
		t.Fatalf("after losing leadership: %v", r.Error)
	}
}

func TestRestartKeepsData(t *testing.T) {
	dir := t.TempDir()
	cfg := standaloneConfig(t, dir, "persist:2")
	b, _ := startBroker(t, cfg)
	ctx := ctxT(t)
	p, err := producer.New(ctx, producer.Config{Bootstrap: []string{b.Addr()}})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 100; i++ {
		if _, err := p.Send(ctx, producer.Record{Topic: "persist", Partition: int32(i % 2), Value: make([]byte, 200)}); err != nil {
			t.Fatal(err)
		}
	}
	p.Close()
	b.Stop()

	b2, _ := startBroker(t, standaloneConfig(t, dir, "persist:2"))
	defer b2.Stop()
	bc := rawClient(t, b2.Addr())
	for part := int32(0); part < 2; part++ {
		lo, _ := bc.ListOffsets(ctx, &pb.ListOffsetsRequest{Topic: "persist", Partition: part, Spec: pb.OffsetSpec_LATEST, CurrentLeaderEpoch: -1})
		if lo.LogEndOffset != 50 || lo.HighWatermark != 50 {
			t.Fatalf("partition %d after restart: %+v", part, lo)
		}
	}
	if segs := b2.Partition(TP{"persist", 0}).log.Segments(); len(segs) < 2 {
		t.Fatalf("expected segment rolls with 4 KiB segments, got %d", len(segs))
	}
}

func TestKillThenRecover(t *testing.T) {
	dir := t.TempDir()
	b, _ := startBroker(t, standaloneConfig(t, dir, "k:1"))
	ctx := ctxT(t)
	bc := rawClient(t, b.Addr())
	batch, _ := storage.EncodeBatch([]storage.Record{{Value: []byte("x")}})
	for i := 0; i < 20; i++ {
		buf := append([]byte(nil), batch...)
		if r, _ := bc.Produce(ctx, &pb.ProduceRequest{Topic: "k", Partition: 0, Acks: 1, LeaderEpoch: -1, Records: buf}); r.Error != nil {
			t.Fatal(r.Error)
		}
	}
	b.Kill()
	b2, _ := startBroker(t, standaloneConfig(t, dir, "k:1"))
	defer b2.Stop()
	// Without fsync the OS still has the writes, so all 20 survive a process kill.
	if leo := b2.Partition(TP{"k", 0}).log.LogEndOffset(); leo != 20 {
		t.Fatalf("LEO after kill = %d", leo)
	}
}
