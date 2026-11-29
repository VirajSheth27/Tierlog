// Package controller implements the Raft-replicated TierLog controller: the
// metadata state machine, broker liveness and the ControllerService API.
package controller

import (
	"encoding/json"
	"fmt"
	"hash/fnv"
	"io"
	"sort"
	"sync"

	"github.com/hashicorp/raft"

	pb "tierlog/gen/tierlog/v1"
	"tierlog/internal/config"
)

// ---- replicated state ----------------------------------------------------

// BrokerRec is a registered broker.
type BrokerRec struct {
	ID           int32  `json:"id"`
	Addr         string `json:"addr"`
	AdminAddr    string `json:"admin_addr"`
	ExternalAddr string `json:"external_addr,omitempty"`
	Incarnation  uint64 `json:"incarnation"`
	Fenced       bool   `json:"fenced"`
}

// TopicRec is a topic and its configuration.
type TopicRec struct {
	Name              string `json:"name"`
	NumPartitions     int32  `json:"num_partitions"`
	ReplicationFactor int32  `json:"replication_factor"`
	MinISR            int32  `json:"min_isr"`
	RetentionMs       int64  `json:"retention_ms"`
	RetentionBytes    int64  `json:"retention_bytes"`
}

// PartitionRec is the replicated state of one partition.
type PartitionRec struct {
	Topic          string  `json:"topic"`
	Partition      int32   `json:"partition"`
	Replicas       []int32 `json:"replicas"`
	Leader         int32   `json:"leader"`
	LeaderEpoch    int32   `json:"leader_epoch"`
	PartitionEpoch int32   `json:"partition_epoch"`
	ISR            []int32 `json:"isr"`
}

func (p *PartitionRec) clone() *PartitionRec {
	c := *p
	c.Replicas = append([]int32(nil), p.Replicas...)
	c.ISR = append([]int32(nil), p.ISR...)
	return &c
}

func partKey(topic string, partition int32) string { return fmt.Sprintf("%s/%d", topic, partition) }

// State is the whole replicated controller state. It is serialized as JSON
// for Raft snapshots.
type State struct {
	// Version is the Raft index of the last applied command; brokers use it
	// to detect metadata changes.
	Version    uint64                   `json:"version"`
	Brokers    map[int32]*BrokerRec     `json:"brokers"`
	Topics     map[string]*TopicRec     `json:"topics"`
	Partitions map[string]*PartitionRec `json:"partitions"`
}

func newState() *State {
	return &State{Brokers: map[int32]*BrokerRec{}, Topics: map[string]*TopicRec{}, Partitions: map[string]*PartitionRec{}}
}

// ---- commands ------------------------------------------------------------

// Command types.
const (
	CmdRegisterBroker = "register_broker"
	CmdCreateTopic    = "create_topic"
	CmdAlterPartition = "alter_partition"
)

// Command is one Raft log entry. Exactly one payload field is set.
type Command struct {
	Type           string             `json:"type"`
	RegisterBroker *BrokerRec         `json:"register_broker,omitempty"`
	CreateTopic    *TopicRec          `json:"create_topic,omitempty"`
	AlterPartition *AlterPartitionCmd `json:"alter_partition,omitempty"`
}

// AlterPartitionCmd is a conditional ISR change requested by a leader.
type AlterPartitionCmd struct {
	Topic          string  `json:"topic"`
	Partition      int32   `json:"partition"`
	BrokerID       int32   `json:"broker_id"`
	LeaderEpoch    int32   `json:"leader_epoch"`
	PartitionEpoch int32   `json:"partition_epoch"`
	NewISR         []int32 `json:"new_isr"`
}

// ApplyResult is returned by FSM.Apply for every command.
type ApplyResult struct {
	Code       pb.ErrorCode
	Message    string
	Partitions []*PartitionRec
}

func fail(code pb.ErrorCode, format string, args ...any) *ApplyResult {
	return &ApplyResult{Code: code, Message: fmt.Sprintf(format, args...)}
}

// ---- FSM -----------------------------------------------------------------

// FSM is the controller state machine. Apply must be deterministic: it never
// reads the clock or random numbers, so every controller reaches the same state.
type FSM struct {
	mu sync.RWMutex
	s  *State
	// onApply is called (outside the lock) after each command; used for metrics.
	onApply func()
}

// NewFSM returns an empty state machine.
func NewFSM() *FSM { return &FSM{s: newState()} }

// Apply implements raft.FSM.
func (f *FSM) Apply(l *raft.Log) any {
	var cmd Command
	if err := json.Unmarshal(l.Data, &cmd); err != nil {
		return fail(pb.ErrorCode_INVALID_REQUEST, "decode command: %v", err)
	}
	f.mu.Lock()
	res := f.applyLocked(&cmd)
	f.s.Version = l.Index
	f.mu.Unlock()
	if f.onApply != nil {
		f.onApply()
	}
	return res
}

func (f *FSM) applyLocked(cmd *Command) *ApplyResult {
	switch cmd.Type {
	case CmdRegisterBroker:
		return f.applyRegisterBroker(cmd.RegisterBroker)
	case CmdCreateTopic:
		return f.applyCreateTopic(cmd.CreateTopic)
	case CmdAlterPartition:
		return f.applyAlterPartition(cmd.AlterPartition)
	default:
		return fail(pb.ErrorCode_INVALID_REQUEST, "unknown command %q", cmd.Type)
	}
}

func (f *FSM) applyRegisterBroker(b *BrokerRec) *ApplyResult {
	if b == nil || b.ID < 0 || b.Addr == "" {
		return fail(pb.ErrorCode_INVALID_REQUEST, "bad broker registration")
	}
	rec := *b
	rec.Fenced = false
	f.s.Brokers[b.ID] = &rec
	return &ApplyResult{}
}

func (f *FSM) applyCreateTopic(t *TopicRec) *ApplyResult {
	if t == nil || !config.ValidTopicName(t.Name) {
		return fail(pb.ErrorCode_INVALID_REQUEST, "invalid topic name")
	}
	if _, ok := f.s.Topics[t.Name]; ok {
		return fail(pb.ErrorCode_TOPIC_ALREADY_EXISTS, "topic %s already exists", t.Name)
	}
	if t.NumPartitions <= 0 || t.ReplicationFactor <= 0 {
		return fail(pb.ErrorCode_INVALID_REQUEST, "partitions and replication factor must be > 0")
	}
	if t.MinISR <= 0 || t.MinISR > t.ReplicationFactor {
		return fail(pb.ErrorCode_INVALID_REQUEST, "min ISR %d must be between 1 and the replication factor %d", t.MinISR, t.ReplicationFactor)
	}
	live := f.liveBrokersLocked()
	if int(t.ReplicationFactor) > len(live) {
		return fail(pb.ErrorCode_INVALID_REQUEST, "replication factor %d exceeds %d live brokers", t.ReplicationFactor, len(live))
	}
	rec := *t
	f.s.Topics[t.Name] = &rec
	// Deterministic round-robin assignment starting at a name-derived offset,
	// so leadership of different topics is spread over the brokers.
	h := fnv.New32a()
	_, _ = h.Write([]byte(t.Name))
	start := int(h.Sum32() % uint32(len(live)))
	res := &ApplyResult{}
	for p := int32(0); p < t.NumPartitions; p++ {
		replicas := make([]int32, t.ReplicationFactor)
		for i := range replicas {
			replicas[i] = live[(start+int(p)+i)%len(live)]
		}
		pr := &PartitionRec{Topic: t.Name, Partition: p, Replicas: replicas, Leader: replicas[0],
			ISR: append([]int32(nil), replicas...)}
		f.s.Partitions[partKey(t.Name, p)] = pr
		res.Partitions = append(res.Partitions, pr.clone())
	}
	return res
}

func (f *FSM) liveBrokersLocked() []int32 {
	var ids []int32
	for id, b := range f.s.Brokers {
		if !b.Fenced {
			ids = append(ids, id)
		}
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}

// applyAlterPartition applies an ISR change only if the requester is the
// current leader and both epochs match, so a deposed leader can never change
// the ISR.
func (f *FSM) applyAlterPartition(c *AlterPartitionCmd) *ApplyResult {
	if c == nil {
		return fail(pb.ErrorCode_INVALID_REQUEST, "missing payload")
	}
	p, ok := f.s.Partitions[partKey(c.Topic, c.Partition)]
	if !ok {
		return fail(pb.ErrorCode_UNKNOWN_TOPIC_OR_PARTITION, "%s-%d", c.Topic, c.Partition)
	}
	if c.BrokerID != p.Leader {
		return &ApplyResult{Code: pb.ErrorCode_NOT_LEADER, Message: "requester is not the leader", Partitions: []*PartitionRec{p.clone()}}
	}
	if c.LeaderEpoch != p.LeaderEpoch {
		return &ApplyResult{Code: pb.ErrorCode_FENCED_LEADER_EPOCH, Message: "stale leader epoch", Partitions: []*PartitionRec{p.clone()}}
	}
	if c.PartitionEpoch != p.PartitionEpoch {
		return &ApplyResult{Code: pb.ErrorCode_STALE_PARTITION_EPOCH, Message: "stale partition epoch", Partitions: []*PartitionRec{p.clone()}}
	}
	seen := map[int32]bool{}
	hasLeader := false
	for _, id := range c.NewISR {
		if seen[id] {
			return fail(pb.ErrorCode_INVALID_REQUEST, "duplicate replica %d in ISR", id)
		}
		seen[id] = true
		if !containsID(p.Replicas, id) {
			return fail(pb.ErrorCode_INVALID_REQUEST, "broker %d is not a replica", id)
		}
		if b, ok := f.s.Brokers[id]; !ok || b.Fenced {
			return fail(pb.ErrorCode_INVALID_REQUEST, "broker %d is not alive", id)
		}
		if id == p.Leader {
			hasLeader = true
		}
	}
	if !hasLeader {
		return fail(pb.ErrorCode_INVALID_REQUEST, "ISR must contain the leader")
	}
	p.ISR = append([]int32(nil), c.NewISR...)
	p.PartitionEpoch++
	return &ApplyResult{Partitions: []*PartitionRec{p.clone()}}
}

func containsID(ids []int32, id int32) bool {
	for _, x := range ids {
		if x == id {
			return true
		}
	}
	return false
}

// ---- reads ---------------------------------------------------------------

// Version returns the last applied index.
func (f *FSM) Version() uint64 {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.s.Version
}

// Broker returns a copy of a broker record.
func (f *FSM) Broker(id int32) (BrokerRec, bool) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	b, ok := f.s.Brokers[id]
	if !ok {
		return BrokerRec{}, false
	}
	return *b, true
}

// Partition returns a copy of a partition record.
func (f *FSM) Partition(topic string, partition int32) (*PartitionRec, bool) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	p, ok := f.s.Partitions[partKey(topic, partition)]
	if !ok {
		return nil, false
	}
	return p.clone(), true
}

// Metadata renders the full state as protocol messages.
func (f *FSM) Metadata() (uint64, []*pb.BrokerInfo, []*pb.TopicInfo, []*pb.PartitionState) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	var brokers []*pb.BrokerInfo
	for _, b := range f.s.Brokers {
		brokers = append(brokers, &pb.BrokerInfo{Id: b.ID, Addr: b.Addr, AdminAddr: b.AdminAddr, ExternalAddr: b.ExternalAddr, Incarnation: b.Incarnation, Fenced: b.Fenced})
	}
	sort.Slice(brokers, func(i, j int) bool { return brokers[i].Id < brokers[j].Id })
	var topics []*pb.TopicInfo
	for _, t := range f.s.Topics {
		topics = append(topics, topicToProto(t))
	}
	sort.Slice(topics, func(i, j int) bool { return topics[i].Name < topics[j].Name })
	var parts []*pb.PartitionState
	for _, p := range f.s.Partitions {
		parts = append(parts, partitionToProto(p))
	}
	sort.Slice(parts, func(i, j int) bool {
		if parts[i].Topic != parts[j].Topic {
			return parts[i].Topic < parts[j].Topic
		}
		return parts[i].Partition < parts[j].Partition
	})
	return f.s.Version, brokers, topics, parts
}

// Counts returns (live brokers, offline partitions).
func (f *FSM) Counts() (int, int) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	offline := 0
	for _, p := range f.s.Partitions {
		if p.Leader < 0 {
			offline++
		}
	}
	return len(f.liveBrokersLocked()), offline
}

func topicToProto(t *TopicRec) *pb.TopicInfo {
	return &pb.TopicInfo{Name: t.Name, NumPartitions: t.NumPartitions, ReplicationFactor: t.ReplicationFactor,
		Config: &pb.TopicConfig{MinInsyncReplicas: t.MinISR, RetentionMs: t.RetentionMs, RetentionBytes: t.RetentionBytes}}
}

func partitionToProto(p *PartitionRec) *pb.PartitionState {
	return &pb.PartitionState{Topic: p.Topic, Partition: p.Partition, Replicas: append([]int32(nil), p.Replicas...),
		Leader: p.Leader, LeaderEpoch: p.LeaderEpoch, PartitionEpoch: p.PartitionEpoch, Isr: append([]int32(nil), p.ISR...),
		RemoteLogStartOffset: -1, RemoteEndOffset: -1}
}

// ---- snapshots -----------------------------------------------------------

// Snapshot implements raft.FSM.
func (f *FSM) Snapshot() (raft.FSMSnapshot, error) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	data, err := json.Marshal(f.s)
	if err != nil {
		return nil, err
	}
	return &fsmSnapshot{data: data}, nil
}

// Restore implements raft.FSM.
func (f *FSM) Restore(rc io.ReadCloser) error {
	defer rc.Close()
	s := newState()
	if err := json.NewDecoder(rc).Decode(s); err != nil {
		return err
	}
	if s.Brokers == nil {
		s.Brokers = map[int32]*BrokerRec{}
	}
	if s.Topics == nil {
		s.Topics = map[string]*TopicRec{}
	}
	if s.Partitions == nil {
		s.Partitions = map[string]*PartitionRec{}
	}
	f.mu.Lock()
	f.s = s
	f.mu.Unlock()
	if f.onApply != nil {
		f.onApply()
	}
	return nil
}

type fsmSnapshot struct{ data []byte }

func (s *fsmSnapshot) Persist(sink raft.SnapshotSink) error {
	if _, err := sink.Write(s.data); err != nil {
		_ = sink.Cancel()
		return err
	}
	return sink.Close()
}

func (s *fsmSnapshot) Release() {}
