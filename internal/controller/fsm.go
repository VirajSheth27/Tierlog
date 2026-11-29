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
	// Remote lists the segments recorded in object storage, ordered by base offset.
	Remote []*RemoteSegRec `json:"remote,omitempty"`
	// LogStartOffset is the earliest retained offset (advanced by retention).
	LogStartOffset int64 `json:"log_start_offset"`
}

func (p *PartitionRec) clone() *PartitionRec {
	c := *p
	c.Replicas = append([]int32(nil), p.Replicas...)
	c.ISR = append([]int32(nil), p.ISR...)
	c.Remote = make([]*RemoteSegRec, len(p.Remote))
	for i, r := range p.Remote {
		cc := *r
		cc.Epochs = append([]EpochRec(nil), r.Epochs...)
		c.Remote[i] = &cc
	}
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
	Groups     map[string]*GroupRec     `json:"groups,omitempty"`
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
	CmdFenceBroker    = "fence_broker"

	CmdCommitRemoteSegment = "commit_remote_segment"
	CmdMarkRemoteDeleting  = "mark_remote_deleting"
	CmdRemoveRemote        = "remove_remote_segments"
)

// Command is one Raft log entry. Exactly one payload field is set.
type Command struct {
	Type           string             `json:"type"`
	RegisterBroker *BrokerRec         `json:"register_broker,omitempty"`
	CreateTopic    *TopicRec          `json:"create_topic,omitempty"`
	AlterPartition *AlterPartitionCmd `json:"alter_partition,omitempty"`
	FenceBroker    *FenceBrokerCmd    `json:"fence_broker,omitempty"`
	CommitRemote   *CommitRemoteCmd   `json:"commit_remote,omitempty"`
	RemoteKeys     *RemoteKeysCmd     `json:"remote_keys,omitempty"`
	BumpGroup      *BumpGroupCmd      `json:"bump_group,omitempty"`
	CommitGroup    *CommitGroupCmd    `json:"commit_group,omitempty"`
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
	// Elections counts partition leader elections performed by the command.
	Elections int
	// Generation is the group generation after a group command.
	Generation int32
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
	case CmdFenceBroker:
		return f.applyFenceBroker(cmd.FenceBroker)
	case CmdCommitRemoteSegment:
		return f.applyCommitRemote(cmd.CommitRemote)
	case CmdMarkRemoteDeleting:
		return f.applyMarkDeleting(cmd.RemoteKeys)
	case CmdRemoveRemote:
		return f.applyRemoveRemote(cmd.RemoteKeys)
	case CmdBumpGroup:
		return f.applyBumpGroup(cmd.BumpGroup)
	case CmdCommitGroup:
		return f.applyCommitGroup(cmd.CommitGroup)
	default:
		return fail(pb.ErrorCode_INVALID_REQUEST, "unknown command %q", cmd.Type)
	}
}

// FenceBrokerCmd declares a broker dead. It applies only to the given
// incarnation, so a broker that re-registered meanwhile is not fenced.
type FenceBrokerCmd struct {
	ID          int32  `json:"id"`
	Incarnation uint64 `json:"incarnation"`
}

// applyRegisterBroker records a broker. A new incarnation of a broker that is
// not yet fenced is a restart the controller did not notice: it is fenced
// first, so its partitions get new leaders and higher epochs before it comes
// back (its unflushed log tail may be gone, so it must not resume leading at
// the same epoch).
func (f *FSM) applyRegisterBroker(b *BrokerRec) *ApplyResult {
	if b == nil || b.ID < 0 || b.Addr == "" {
		return fail(pb.ErrorCode_INVALID_REQUEST, "bad broker registration")
	}
	res := &ApplyResult{}
	if cur, ok := f.s.Brokers[b.ID]; ok && !cur.Fenced && cur.Incarnation != b.Incarnation {
		res.Elections += f.fenceLocked(b.ID)
	}
	rec := *b
	rec.Fenced = false
	f.s.Brokers[b.ID] = &rec
	res.Elections += f.electOfflineLocked()
	return res
}

func (f *FSM) applyFenceBroker(c *FenceBrokerCmd) *ApplyResult {
	if c == nil {
		return fail(pb.ErrorCode_INVALID_REQUEST, "missing payload")
	}
	cur, ok := f.s.Brokers[c.ID]
	if !ok || cur.Fenced || cur.Incarnation != c.Incarnation {
		return &ApplyResult{} // already fenced or re-registered: nothing to do
	}
	return &ApplyResult{Elections: f.fenceLocked(c.ID)}
}

// fenceLocked marks a broker dead and moves leadership away from it.
//
//   - Partitions it led get a new leader chosen ONLY from the ISR, among
//     replicas that are alive, in replica order. Leader epoch and partition
//     epoch are bumped, so requests from the old leader are rejected.
//   - If no ISR member is alive the partition goes offline (leader -1, epoch
//     bumped) and the ISR is left unchanged: whichever ISR member returns
//     first has all committed data and will be elected. No unclean election.
//   - Partitions where it was an in-sync follower drop it from the ISR (but
//     the ISR never becomes empty).
func (f *FSM) fenceLocked(id int32) int {
	f.s.Brokers[id].Fenced = true
	elections := 0
	for _, key := range f.sortedPartitionKeys() {
		p := f.s.Partitions[key]
		if p.Leader == id {
			p.Leader = f.pickLeaderLocked(p, id)
			p.LeaderEpoch++
			p.PartitionEpoch++
			if p.Leader >= 0 {
				p.ISR = without(p.ISR, id)
			}
			elections++
		} else if containsID(p.ISR, id) && len(p.ISR) > 1 {
			p.ISR = without(p.ISR, id)
			p.PartitionEpoch++
		}
	}
	return elections
}

// electOfflineLocked elects a leader for every offline partition that has a
// live ISR member.
func (f *FSM) electOfflineLocked() int {
	elections := 0
	for _, key := range f.sortedPartitionKeys() {
		p := f.s.Partitions[key]
		if p.Leader >= 0 {
			continue
		}
		if l := f.pickLeaderLocked(p, -1); l >= 0 {
			p.Leader = l
			p.LeaderEpoch++
			p.PartitionEpoch++
			// Members still fenced cannot be in-sync with the new leader.
			var isr []int32
			for _, r := range p.ISR {
				if b, ok := f.s.Brokers[r]; ok && !b.Fenced {
					isr = append(isr, r)
				}
			}
			p.ISR = isr
			elections++
		}
	}
	return elections
}

// pickLeaderLocked returns the first replica (in replica order) that is in
// the ISR, alive and not exclude; -1 if there is none.
func (f *FSM) pickLeaderLocked(p *PartitionRec, exclude int32) int32 {
	for _, r := range p.Replicas {
		if r == exclude || !containsID(p.ISR, r) {
			continue
		}
		if b, ok := f.s.Brokers[r]; ok && !b.Fenced {
			return r
		}
	}
	return -1
}

func (f *FSM) sortedPartitionKeys() []string {
	keys := make([]string, 0, len(f.s.Partitions))
	for k := range f.s.Partitions {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

func without(ids []int32, id int32) []int32 {
	out := make([]int32, 0, len(ids))
	for _, x := range ids {
		if x != id {
			out = append(out, x)
		}
	}
	return out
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
		RemoteLogStartOffset: p.remoteStart(), RemoteEndOffset: p.remoteEnd(), LogStartOffset: p.LogStartOffset}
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
