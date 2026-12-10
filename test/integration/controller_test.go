// Package integration runs whole-cluster tests against in-process
// controllers and brokers.
package integration

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"tierlog/client/consumer"
	"tierlog/client/producer"
	pb "tierlog/gen/tierlog/v1"
	"tierlog/internal/broker"
	"tierlog/internal/testcluster"
)

func testCtx(t *testing.T, d time.Duration) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), d)
	t.Cleanup(cancel)
	return ctx
}

func TestControllerElectsLeaderAndRedirects(t *testing.T) {
	c := testcluster.New(t, testcluster.Options{Brokers: 1})
	ctx := testCtx(t, 30*time.Second)
	leader := c.LeaderController()
	leaderAddr := c.Controllers[leader].Cfg.ListenAddr

	for i, n := range c.Controllers {
		conn, err := grpc.NewClient(n.Cfg.ListenAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			t.Fatal(err)
		}
		cl := pb.NewControllerServiceClient(conn)
		st, err := cl.ControllerStatus(ctx, &pb.ControllerStatusRequest{})
		if err != nil {
			t.Fatal(err)
		}
		if st.LeaderAddr != leaderAddr {
			t.Errorf("node %d reports leader %q, want %q", i, st.LeaderAddr, leaderAddr)
		}
		md, err := cl.GetMetadata(ctx, &pb.GetMetadataRequest{})
		if err != nil {
			t.Fatal(err)
		}
		if i != leader && (md.Error.GetCode() != pb.ErrorCode_NOT_CONTROLLER || md.LeaderHint != leaderAddr) {
			t.Errorf("follower %d: error %v hint %q", i, md.Error, md.LeaderHint)
		}
		if i == leader && md.Error != nil {
			t.Errorf("leader returned error %v", md.Error)
		}
		conn.Close()
	}
}

func TestTopicCreateAndProduceThroughControllerMetadata(t *testing.T) {
	c := testcluster.New(t, testcluster.Options{})
	ctx := testCtx(t, 60*time.Second)
	// RF=1 so writes commit without replication (follower fetching arrives in milestone 5).
	parts := c.CreateTopic(ctx, "events", 3, 1, 1)
	leaders := map[int32]bool{}
	for _, p := range parts {
		leaders[p.Leader] = true
	}
	if len(leaders) != 3 {
		t.Fatalf("expected the 3 partitions to be led by 3 different brokers, got %v", leaders)
	}
	// Every broker eventually serves the same metadata version.
	md := c.Metadata(ctx)
	c.WaitFor(10*time.Second, "brokers caught up on metadata", func() bool {
		for _, n := range c.Brokers {
			if n.Broker().Metadata().Version < md.MetadataVersion {
				return false
			}
		}
		return true
	})

	p, err := producer.New(ctx, producer.Config{Bootstrap: c.Bootstrap()[:1], Acks: producer.AcksAll})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	for i := 0; i < 90; i++ {
		if _, err := p.Send(ctx, producer.Record{Topic: "events", Partition: -1, Value: []byte(fmt.Sprint(i))}); err != nil {
			t.Fatalf("send %d: %v", i, err)
		}
	}
	cons, err := consumer.New(ctx, consumer.Config{Bootstrap: c.Bootstrap()[2:], MaxWait: 50 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer cons.Close()
	tps, _ := cons.PartitionsFor(ctx, "events")
	cons.Assign(tps...)
	n := 0
	for n < 90 {
		recs, err := cons.Poll(ctx)
		if err != nil {
			t.Fatal(err)
		}
		n += len(recs)
	}
	if n != 90 {
		t.Fatalf("consumed %d", n)
	}
}

func TestControllerFailoverKeepsState(t *testing.T) {
	c := testcluster.New(t, testcluster.Options{})
	ctx := testCtx(t, 90*time.Second)
	c.CreateTopic(ctx, "before", 2, 3, 2)
	old := c.LeaderController()
	c.StopController(old)

	newLeader := c.WaitForControllerLeader(15 * time.Second)
	if newLeader == old {
		t.Fatal("stopped controller is still leader")
	}
	md := c.Metadata(ctx)
	found := false
	for _, tp := range md.Topics {
		found = found || tp.Name == "before"
	}
	if !found {
		t.Fatal("topic lost after controller failover")
	}
	// Brokers keep heartbeating to the new leader: still registered and unfenced.
	for _, b := range md.Brokers {
		if b.Fenced {
			t.Fatalf("broker %d fenced after controller failover", b.Id)
		}
	}
	// Writes through the new leader work, and brokers learn about them.
	c.CreateTopic(ctx, "after", 1, 3, 2)

	// The old leader comes back as a follower and catches up.
	c.StartController(old)
	c.WaitFor(15*time.Second, "restarted controller catches up", func() bool {
		n := c.Controllers[old].C
		return n.FSM().Version() >= c.Controllers[c.LeaderController()].C.FSM().Version()
	})
	if _, ok := c.Controllers[old].C.FSM().Partition("after", 0); !ok {
		t.Fatal("restarted controller missing topic created while it was down")
	}
}

func TestFullControllerRestartRestoresFromSnapshot(t *testing.T) {
	c := testcluster.New(t, testcluster.Options{
		Brokers:             3,
		ExtraControllerArgs: []string{"--raft-snapshot-threshold", "8", "--raft-snapshot-interval", "300ms"},
	})
	ctx := testCtx(t, 120*time.Second)
	for i := 0; i < 12; i++ {
		c.CreateTopic(ctx, fmt.Sprintf("t%d", i), 1, 2, 1)
	}
	before := c.Metadata(ctx)
	// Make sure every node actually wrote a snapshot, so the restart below
	// exercises FSM.Restore and not just log replay.
	c.WaitFor(20*time.Second, "snapshots on every controller", func() bool {
		for _, n := range c.Controllers {
			dirs, _ := filepath.Glob(filepath.Join(n.Cfg.DataDir, "snapshots", "*", "state.bin"))
			if len(dirs) == 0 {
				return false
			}
		}
		return true
	})
	for i := range c.Controllers {
		c.StopController(i)
	}
	for i := range c.Controllers {
		c.StartController(i)
	}
	c.WaitForControllerLeader(20 * time.Second)
	after := c.Metadata(ctx)
	if len(after.Topics) != len(before.Topics) || len(after.Partitions) != len(before.Partitions) {
		t.Fatalf("state lost: %d topics before, %d after", len(before.Topics), len(after.Topics))
	}
	for i := range before.Partitions {
		b, a := before.Partitions[i], after.Partitions[i]
		if b.Topic != a.Topic || b.Leader != a.Leader || b.LeaderEpoch != a.LeaderEpoch {
			t.Fatalf("partition %d differs: %v vs %v", i, b, a)
		}
	}
}

func TestBrokerRestartReregisters(t *testing.T) {
	c := testcluster.New(t, testcluster.Options{Brokers: 2})
	ctx := testCtx(t, 60*time.Second)
	c.CreateTopic(ctx, "r", 1, 2, 1)
	inc := func() uint64 {
		for _, b := range c.Metadata(ctx).Brokers {
			if b.Id == 2 {
				return b.Incarnation
			}
		}
		return 0
	}
	before := inc()
	c.StopBroker(1)
	c.StartBroker(1)
	c.WaitFor(10*time.Second, "new incarnation registered", func() bool { return inc() != before })
	c.WaitFor(10*time.Second, "restarted broker hosts its replica again", func() bool {
		b := c.Brokers[1].Broker()
		return b != nil && b.Partition(broker.TP{Topic: "r", Partition: 0}) != nil
	})
}
