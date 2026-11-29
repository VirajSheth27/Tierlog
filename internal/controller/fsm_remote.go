package controller

import (
	pb "tierlog/gen/tierlog/v1"
)

// RemoteSegRec is one segment recorded in object storage.
type RemoteSegRec struct {
	Base         int64      `json:"base"`
	End          int64      `json:"end"` // inclusive
	Key          string     `json:"key"` // object key prefix (".log" / ".index" appended)
	Size         int64      `json:"size"`
	CRC          uint32     `json:"crc"`
	Epochs       []EpochRec `json:"epochs,omitempty"`
	MaxTimestamp int64      `json:"max_ts"`
	Deleting     bool       `json:"deleting,omitempty"`
}

// EpochRec is a (leader epoch, start offset) pair covered by a remote segment.
type EpochRec struct {
	Epoch int32 `json:"e"`
	Start int64 `json:"s"`
}

// CommitRemoteCmd records an uploaded segment. It is fenced by the leader epoch.
type CommitRemoteCmd struct {
	Topic       string       `json:"topic"`
	Partition   int32        `json:"partition"`
	BrokerID    int32        `json:"broker_id"`
	LeaderEpoch int32        `json:"leader_epoch"`
	Segment     RemoteSegRec `json:"segment"`
}

// RemoteKeysCmd names remote segments of a partition (by object key).
type RemoteKeysCmd struct {
	Topic     string   `json:"topic"`
	Partition int32    `json:"partition"`
	Keys      []string `json:"keys"`
}

// remoteEnd is the last offset held in object storage (-1 if none).
func (p *PartitionRec) remoteEnd() int64 {
	end := int64(-1)
	for _, r := range p.Remote {
		if !r.Deleting && r.End > end {
			end = r.End
		}
	}
	return end
}

// remoteStart is the first readable remote offset (-1 if nothing is tiered).
func (p *PartitionRec) remoteStart() int64 {
	for _, r := range p.Remote {
		if r.Deleting {
			continue
		}
		if r.Base < p.LogStartOffset {
			return p.LogStartOffset
		}
		return r.Base
	}
	return -1
}

// applyCommitRemote accepts an uploaded segment only from the current leader
// in its current epoch, and only if it extends the remote log contiguously.
// Committing the exact same range twice returns ALREADY_COMMITTED, which
// makes a retried upload (e.g. after a lost response) safe.
func (f *FSM) applyCommitRemote(c *CommitRemoteCmd) *ApplyResult {
	if c == nil {
		return fail(pb.ErrorCode_INVALID_REQUEST, "missing payload")
	}
	p, ok := f.s.Partitions[partKey(c.Topic, c.Partition)]
	if !ok {
		return fail(pb.ErrorCode_UNKNOWN_TOPIC_OR_PARTITION, "%s-%d", c.Topic, c.Partition)
	}
	if c.BrokerID != p.Leader {
		return fail(pb.ErrorCode_NOT_LEADER, "broker %d is not the leader", c.BrokerID)
	}
	if c.LeaderEpoch != p.LeaderEpoch {
		return fail(pb.ErrorCode_FENCED_LEADER_EPOCH, "stale leader epoch %d (current %d)", c.LeaderEpoch, p.LeaderEpoch)
	}
	s := c.Segment
	if s.Key == "" || s.End < s.Base || s.Base < 0 {
		return fail(pb.ErrorCode_INVALID_REQUEST, "bad segment [%d,%d] key %q", s.Base, s.End, s.Key)
	}
	for _, r := range p.Remote {
		if r.Base == s.Base && r.End == s.End && !r.Deleting {
			return &ApplyResult{Code: pb.ErrorCode_ALREADY_COMMITTED, Message: "segment already committed as " + r.Key}
		}
	}
	end := p.remoteEnd()
	if end >= 0 && (s.Base > end+1 || s.End <= end) {
		return fail(pb.ErrorCode_INVALID_REQUEST, "segment [%d,%d] does not extend remote end %d contiguously", s.Base, s.End, end)
	}
	rec := s
	rec.Deleting = false
	rec.Epochs = append([]EpochRec(nil), s.Epochs...)
	p.Remote = append(p.Remote, &rec)
	return &ApplyResult{Partitions: []*PartitionRec{p.clone()}}
}

// applyMarkDeleting hides segments from readers before their objects are
// deleted (retention), and advances the log start offset past them.
func (f *FSM) applyMarkDeleting(c *RemoteKeysCmd) *ApplyResult {
	if c == nil {
		return fail(pb.ErrorCode_INVALID_REQUEST, "missing payload")
	}
	p, ok := f.s.Partitions[partKey(c.Topic, c.Partition)]
	if !ok {
		return fail(pb.ErrorCode_UNKNOWN_TOPIC_OR_PARTITION, "%s-%d", c.Topic, c.Partition)
	}
	keys := map[string]bool{}
	for _, k := range c.Keys {
		keys[k] = true
	}
	for _, r := range p.Remote {
		if keys[r.Key] {
			r.Deleting = true
			if r.End+1 > p.LogStartOffset {
				p.LogStartOffset = r.End + 1
			}
		}
	}
	return &ApplyResult{Partitions: []*PartitionRec{p.clone()}}
}

// applyRemoveRemote forgets segments whose objects have been deleted. Only
// segments already marked deleting can be removed.
func (f *FSM) applyRemoveRemote(c *RemoteKeysCmd) *ApplyResult {
	if c == nil {
		return fail(pb.ErrorCode_INVALID_REQUEST, "missing payload")
	}
	p, ok := f.s.Partitions[partKey(c.Topic, c.Partition)]
	if !ok {
		return fail(pb.ErrorCode_UNKNOWN_TOPIC_OR_PARTITION, "%s-%d", c.Topic, c.Partition)
	}
	keys := map[string]bool{}
	for _, k := range c.Keys {
		keys[k] = true
	}
	kept := make([]*RemoteSegRec, 0, len(p.Remote))
	for _, r := range p.Remote {
		if !(keys[r.Key] && r.Deleting) {
			kept = append(kept, r)
		}
	}
	p.Remote = kept
	return &ApplyResult{}
}

func remoteToProto(r *RemoteSegRec) *pb.RemoteSegment {
	out := &pb.RemoteSegment{BaseOffset: r.Base, EndOffset: r.End, ObjectKey: r.Key, SizeBytes: r.Size,
		Crc: r.CRC, MaxTimestampMs: r.MaxTimestamp, State: pb.RemoteSegmentState_COMMITTED}
	if r.Deleting {
		out.State = pb.RemoteSegmentState_DELETING
	}
	for _, e := range r.Epochs {
		out.Epochs = append(out.Epochs, &pb.EpochEntry{Epoch: e.Epoch, StartOffset: e.Start})
	}
	return out
}

// RemoteSegments returns the remote segments of a partition.
func (f *FSM) RemoteSegments(topic string, partition int32) ([]*pb.RemoteSegment, bool) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	p, ok := f.s.Partitions[partKey(topic, partition)]
	if !ok {
		return nil, false
	}
	out := make([]*pb.RemoteSegment, 0, len(p.Remote))
	for _, r := range p.Remote {
		out = append(out, remoteToProto(r))
	}
	return out, true
}

// RemoteState is a snapshot of one partition's remote segments plus its
// topic's retention settings (for the retention and orphan loops).
type RemoteState struct {
	Topic          string
	Partition      int32
	RetentionMs    int64
	RetentionBytes int64
	Segments       []RemoteSegRec
}

// AllRemote returns the remote state of every partition.
func (f *FSM) AllRemote() []RemoteState {
	f.mu.RLock()
	defer f.mu.RUnlock()
	var out []RemoteState
	for _, key := range f.sortedPartitionKeys() {
		p := f.s.Partitions[key]
		rs := RemoteState{Topic: p.Topic, Partition: p.Partition}
		if t, ok := f.s.Topics[p.Topic]; ok {
			rs.RetentionMs, rs.RetentionBytes = t.RetentionMs, t.RetentionBytes
		}
		for _, r := range p.Remote {
			rs.Segments = append(rs.Segments, *r)
		}
		out = append(out, rs)
	}
	return out
}
