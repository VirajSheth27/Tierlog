package controller

import (
	"math/rand"
	"testing"
)

func fence(a *applier, id int32) *ApplyResult {
	b, _ := a.f.Broker(id)
	return a.apply(&Command{Type: CmdFenceBroker, FenceBroker: &FenceBrokerCmd{ID: id, Incarnation: b.Incarnation}})
}

func TestFenceElectsFromISRAndBumpsEpoch(t *testing.T) {
	a := &applier{t: t, f: NewFSM()}
	register(a, 1, 2, 3)
	a.apply(&Command{Type: CmdCreateTopic, CreateTopic: &TopicRec{Name: "t", NumPartitions: 1, ReplicationFactor: 3, MinISR: 2}})
	p, _ := a.f.Partition("t", 0)
	old := p.Leader
	// Shrink the ISR so one follower is out of sync.
	var inSync, outOfSync int32
	for _, r := range p.Replicas {
		if r != old {
			if inSync == 0 {
				inSync = r
			} else {
				outOfSync = r
			}
		}
	}
	a.apply(&Command{Type: CmdAlterPartition, AlterPartition: &AlterPartitionCmd{Topic: "t", BrokerID: old, NewISR: []int32{old, inSync}}})

	res := fence(a, old)
	p, _ = a.f.Partition("t", 0)
	if res.Elections != 1 || p.Leader != inSync || p.LeaderEpoch != 1 {
		t.Fatalf("after fencing leader: leader=%d epoch=%d elections=%d (out-of-sync replica %d must not win)", p.Leader, p.LeaderEpoch, res.Elections, outOfSync)
	}
	if containsID(p.ISR, old) {
		t.Fatalf("fenced leader still in ISR %v", p.ISR)
	}
	// Fencing the last in-sync replica: no eligible leader -> offline, ISR kept.
	fence(a, inSync)
	p, _ = a.f.Partition("t", 0)
	if p.Leader != -1 || p.LeaderEpoch != 2 || len(p.ISR) != 1 || p.ISR[0] != inSync {
		t.Fatalf("expected offline partition with ISR [%d], got leader=%d epoch=%d isr=%v", inSync, p.Leader, p.LeaderEpoch, p.ISR)
	}
	// The out-of-sync replica re-registering does NOT bring the partition online.
	a.apply(&Command{Type: CmdRegisterBroker, RegisterBroker: &BrokerRec{ID: outOfSync, Addr: "b:1", Incarnation: 2}})
	if p, _ = a.f.Partition("t", 0); p.Leader != -1 {
		t.Fatalf("unclean election: out-of-sync broker %d became leader", p.Leader)
	}
	// The last ISR member returning is elected.
	a.apply(&Command{Type: CmdRegisterBroker, RegisterBroker: &BrokerRec{ID: inSync, Addr: "b:1", Incarnation: 2}})
	if p, _ = a.f.Partition("t", 0); p.Leader != inSync || p.LeaderEpoch != 3 {
		t.Fatalf("returning ISR member not elected: leader=%d epoch=%d", p.Leader, p.LeaderEpoch)
	}
}

func TestStaleFenceIgnoredAndFastRestartMovesLeadership(t *testing.T) {
	a := &applier{t: t, f: NewFSM()}
	register(a, 1, 2, 3)
	a.apply(&Command{Type: CmdCreateTopic, CreateTopic: &TopicRec{Name: "t", NumPartitions: 1, ReplicationFactor: 3, MinISR: 2}})
	p, _ := a.f.Partition("t", 0)
	leader := p.Leader
	// A fence for an old incarnation is ignored.
	a.apply(&Command{Type: CmdFenceBroker, FenceBroker: &FenceBrokerCmd{ID: leader, Incarnation: 99}})
	if b, _ := a.f.Broker(leader); b.Fenced {
		t.Fatal("stale fence applied")
	}
	// The leader restarts before its session expires (new incarnation):
	// leadership moves away and the epoch is bumped.
	a.apply(&Command{Type: CmdRegisterBroker, RegisterBroker: &BrokerRec{ID: leader, Addr: "b:1", Incarnation: 7}})
	p, _ = a.f.Partition("t", 0)
	if p.Leader == leader || p.LeaderEpoch != 1 {
		t.Fatalf("fast restart kept leadership: leader=%d epoch=%d", p.Leader, p.LeaderEpoch)
	}
	if b, _ := a.f.Broker(leader); b.Fenced {
		t.Fatal("re-registered broker should be unfenced")
	}
}

// TestFencePropertyLeaderAlwaysFromISR fences and revives random brokers and
// checks the invariants after every step.
func TestFencePropertyLeaderAlwaysFromISR(t *testing.T) {
	rng := rand.New(rand.NewSource(7))
	for round := 0; round < 200; round++ {
		a := &applier{t: t, f: NewFSM()}
		ids := []int32{1, 2, 3, 4, 5}
		register(a, ids...)
		a.apply(&Command{Type: CmdCreateTopic, CreateTopic: &TopicRec{Name: "t", NumPartitions: 4, ReplicationFactor: 3, MinISR: 2}})
		inc := uint64(10)
		prevEpoch := map[int32]int32{}
		for step := 0; step < 30; step++ {
			id := ids[rng.Intn(len(ids))]
			// Remember the ISR before the step: a new leader must come from it.
			prevISR := map[int32][]int32{}
			for part := int32(0); part < 4; part++ {
				p, _ := a.f.Partition("t", part)
				prevISR[part] = p.ISR
			}
			if b, _ := a.f.Broker(id); b.Fenced || rng.Intn(3) == 0 {
				inc++
				a.apply(&Command{Type: CmdRegisterBroker, RegisterBroker: &BrokerRec{ID: id, Addr: "b:1", Incarnation: inc}})
			} else {
				fence(a, id)
			}
			for part := int32(0); part < 4; part++ {
				p, _ := a.f.Partition("t", part)
				if p.LeaderEpoch < prevEpoch[part] {
					t.Fatalf("epoch went backwards")
				}
				if p.Leader >= 0 {
					if !containsID(p.ISR, p.Leader) {
						t.Fatalf("leader %d not in ISR %v", p.Leader, p.ISR)
					}
					if b, _ := a.f.Broker(p.Leader); b.Fenced {
						t.Fatalf("fenced broker %d is leader", p.Leader)
					}
					if p.LeaderEpoch != prevEpoch[part] && !containsID(prevISR[part], p.Leader) {
						t.Fatalf("new leader %d was not in the previous ISR %v", p.Leader, prevISR[part])
					}
				}
				if len(p.ISR) == 0 {
					t.Fatal("empty ISR")
				}
				prevEpoch[part] = p.LeaderEpoch
			}
		}
	}
}
