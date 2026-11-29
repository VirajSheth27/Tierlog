package controller

import (
	"bytes"
	"encoding/json"
	"io"
	"reflect"
	"testing"

	"github.com/hashicorp/raft"

	pb "tierlog/gen/tierlog/v1"
)

type applier struct {
	t   *testing.T
	f   *FSM
	idx uint64
	log []*raft.Log
}

func (a *applier) apply(cmd *Command) *ApplyResult {
	a.t.Helper()
	data, err := json.Marshal(cmd)
	if err != nil {
		a.t.Fatal(err)
	}
	a.idx++
	l := &raft.Log{Index: a.idx, Data: data}
	a.log = append(a.log, l)
	return a.f.Apply(l).(*ApplyResult)
}

func register(a *applier, ids ...int32) {
	for _, id := range ids {
		if r := a.apply(&Command{Type: CmdRegisterBroker, RegisterBroker: &BrokerRec{ID: id, Addr: "b:1", Incarnation: 1}}); r.Code != 0 {
			a.t.Fatalf("register %d: %v", id, r.Message)
		}
	}
}

func TestCreateTopicAssignment(t *testing.T) {
	a := &applier{t: t, f: NewFSM()}
	register(a, 1, 2, 3)
	r := a.apply(&Command{Type: CmdCreateTopic, CreateTopic: &TopicRec{Name: "orders", NumPartitions: 6, ReplicationFactor: 3, MinISR: 2}})
	if r.Code != 0 || len(r.Partitions) != 6 {
		t.Fatalf("create: %+v", r)
	}
	leaders := map[int32]int{}
	for _, p := range r.Partitions {
		if len(p.Replicas) != 3 || p.Leader != p.Replicas[0] || !reflect.DeepEqual(p.ISR, p.Replicas) {
			t.Fatalf("bad partition %+v", p)
		}
		seen := map[int32]bool{}
		for _, id := range p.Replicas {
			if seen[id] {
				t.Fatalf("duplicate replica in %+v", p)
			}
			seen[id] = true
		}
		leaders[p.Leader]++
	}
	if len(leaders) != 3 || leaders[1] != 2 || leaders[2] != 2 || leaders[3] != 2 {
		t.Fatalf("leadership not spread evenly: %v", leaders)
	}
	if r := a.apply(&Command{Type: CmdCreateTopic, CreateTopic: &TopicRec{Name: "orders", NumPartitions: 1, ReplicationFactor: 1, MinISR: 1}}); r.Code != pb.ErrorCode_TOPIC_ALREADY_EXISTS {
		t.Fatalf("duplicate topic: %v", r.Code)
	}
	if r := a.apply(&Command{Type: CmdCreateTopic, CreateTopic: &TopicRec{Name: "big", NumPartitions: 1, ReplicationFactor: 4, MinISR: 1}}); r.Code != pb.ErrorCode_INVALID_REQUEST {
		t.Fatalf("rf > brokers: %v", r.Code)
	}
	if r := a.apply(&Command{Type: CmdCreateTopic, CreateTopic: &TopicRec{Name: "bad/name", NumPartitions: 1, ReplicationFactor: 1, MinISR: 1}}); r.Code != pb.ErrorCode_INVALID_REQUEST {
		t.Fatalf("bad name: %v", r.Code)
	}
	if r := a.apply(&Command{Type: CmdCreateTopic, CreateTopic: &TopicRec{Name: "isr", NumPartitions: 1, ReplicationFactor: 2, MinISR: 3}}); r.Code != pb.ErrorCode_INVALID_REQUEST {
		t.Fatalf("min isr > rf: %v", r.Code)
	}
}

func TestAlterPartitionIsConditional(t *testing.T) {
	a := &applier{t: t, f: NewFSM()}
	register(a, 1, 2, 3)
	r := a.apply(&Command{Type: CmdCreateTopic, CreateTopic: &TopicRec{Name: "t", NumPartitions: 1, ReplicationFactor: 3, MinISR: 2}})
	p := r.Partitions[0]
	leader := p.Leader
	var follower int32
	for _, id := range p.Replicas {
		if id != leader {
			follower = id
			break
		}
	}
	shrunk := []int32{}
	for _, id := range p.ISR {
		if id != follower {
			shrunk = append(shrunk, id)
		}
	}
	cases := []struct {
		name string
		cmd  AlterPartitionCmd
		want pb.ErrorCode
	}{
		{"not leader", AlterPartitionCmd{Topic: "t", BrokerID: follower, NewISR: shrunk}, pb.ErrorCode_NOT_LEADER},
		{"stale leader epoch", AlterPartitionCmd{Topic: "t", BrokerID: leader, LeaderEpoch: -1, NewISR: shrunk}, pb.ErrorCode_FENCED_LEADER_EPOCH},
		{"stale partition epoch", AlterPartitionCmd{Topic: "t", BrokerID: leader, PartitionEpoch: 7, NewISR: shrunk}, pb.ErrorCode_STALE_PARTITION_EPOCH},
		{"leader missing", AlterPartitionCmd{Topic: "t", BrokerID: leader, NewISR: []int32{follower}}, pb.ErrorCode_INVALID_REQUEST},
		{"non replica", AlterPartitionCmd{Topic: "t", BrokerID: leader, NewISR: []int32{leader, 9}}, pb.ErrorCode_INVALID_REQUEST},
		{"unknown partition", AlterPartitionCmd{Topic: "x", BrokerID: leader, NewISR: shrunk}, pb.ErrorCode_UNKNOWN_TOPIC_OR_PARTITION},
		{"ok", AlterPartitionCmd{Topic: "t", BrokerID: leader, NewISR: shrunk}, pb.ErrorCode_NONE},
		{"replayed after success", AlterPartitionCmd{Topic: "t", BrokerID: leader, NewISR: shrunk}, pb.ErrorCode_STALE_PARTITION_EPOCH},
	}
	for _, tc := range cases {
		cmd := tc.cmd
		if got := a.apply(&Command{Type: CmdAlterPartition, AlterPartition: &cmd}); got.Code != tc.want {
			t.Errorf("%s: got %v (%s), want %v", tc.name, got.Code, got.Message, tc.want)
		}
	}
	cur, _ := a.f.Partition("t", 0)
	if len(cur.ISR) != 2 || cur.PartitionEpoch != 1 || cur.LeaderEpoch != 0 {
		t.Fatalf("after alter: %+v", cur)
	}
}

func TestSnapshotRestoreAndDeterminism(t *testing.T) {
	a := &applier{t: t, f: NewFSM()}
	register(a, 1, 2, 3, 4)
	a.apply(&Command{Type: CmdCreateTopic, CreateTopic: &TopicRec{Name: "a", NumPartitions: 3, ReplicationFactor: 3, MinISR: 2}})
	a.apply(&Command{Type: CmdCreateTopic, CreateTopic: &TopicRec{Name: "b", NumPartitions: 2, ReplicationFactor: 2, MinISR: 1, RetentionMs: 1000}})
	register(a, 2) // re-registration (new incarnation would be applied the same way)

	// Snapshot -> restore into a fresh FSM gives identical state.
	snap, err := a.f.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	sink := &memSink{}
	if err := snap.Persist(sink); err != nil {
		t.Fatal(err)
	}
	f2 := NewFSM()
	if err := f2.Restore(io.NopCloser(bytes.NewReader(sink.Bytes()))); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(dump(t, a.f), dump(t, f2)) {
		t.Fatal("restored state differs")
	}

	// Replaying the same log on another FSM gives identical state.
	f3 := NewFSM()
	for _, l := range a.log {
		f3.Apply(l)
	}
	if !reflect.DeepEqual(dump(t, a.f), dump(t, f3)) {
		t.Fatal("replayed state differs: FSM is not deterministic")
	}
	if f3.Version() != uint64(len(a.log)) {
		t.Fatalf("version %d", f3.Version())
	}
}

func dump(t *testing.T, f *FSM) string {
	f.mu.RLock()
	defer f.mu.RUnlock()
	b, err := json.Marshal(f.s)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

type memSink struct{ bytes.Buffer }

func (m *memSink) ID() string    { return "mem" }
func (m *memSink) Cancel() error { return nil }
func (m *memSink) Close() error  { return nil }
