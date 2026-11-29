package controller

import (
	"sort"

	pb "tierlog/gen/tierlog/v1"
)

// GroupRec is the durable part of a consumer group: its generation (which
// fences commits from members of an older generation) and committed offsets.
// Membership itself is soft state held by the controller leader.
type GroupRec struct {
	Generation int32            `json:"generation"`
	Offsets    map[string]int64 `json:"offsets"` // partKey -> next offset to consume
}

// Group command payloads.
type (
	// BumpGroupCmd starts a new generation of a group.
	BumpGroupCmd struct {
		Group string `json:"group"`
	}
	// CommitGroupCmd commits offsets. Generation < 0 is a commit from a
	// consumer that manages its own assignment (no generation check).
	CommitGroupCmd struct {
		Group      string           `json:"group"`
		Generation int32            `json:"generation"`
		Offsets    map[string]int64 `json:"offsets"`
	}
)

// Group command types.
const (
	CmdBumpGroup   = "bump_group_generation"
	CmdCommitGroup = "commit_group_offsets"
)

func (f *FSM) groupLocked(name string) *GroupRec {
	if f.s.Groups == nil {
		f.s.Groups = map[string]*GroupRec{}
	}
	g, ok := f.s.Groups[name]
	if !ok {
		g = &GroupRec{Offsets: map[string]int64{}}
		f.s.Groups[name] = g
	}
	return g
}

func (f *FSM) applyBumpGroup(c *BumpGroupCmd) *ApplyResult {
	if c == nil || c.Group == "" {
		return fail(pb.ErrorCode_INVALID_REQUEST, "missing group")
	}
	g := f.groupLocked(c.Group)
	g.Generation++
	return &ApplyResult{Generation: g.Generation}
}

func (f *FSM) applyCommitGroup(c *CommitGroupCmd) *ApplyResult {
	if c == nil || c.Group == "" {
		return fail(pb.ErrorCode_INVALID_REQUEST, "missing group")
	}
	g := f.groupLocked(c.Group)
	if c.Generation >= 0 && c.Generation != g.Generation {
		return fail(pb.ErrorCode_ILLEGAL_GENERATION, "generation %d is stale (current %d)", c.Generation, g.Generation)
	}
	for k, v := range c.Offsets {
		g.Offsets[k] = v
	}
	return &ApplyResult{Generation: g.Generation}
}

// GroupInfo returns a group's generation and committed offsets.
func (f *FSM) GroupInfo(name string) (int32, []*pb.PartitionOffset) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	g, ok := f.s.Groups[name]
	if !ok {
		return 0, nil
	}
	var out []*pb.PartitionOffset
	for k, v := range g.Offsets {
		topic, part, ok := splitPartKey(k)
		if !ok {
			continue
		}
		out = append(out, &pb.PartitionOffset{Topic: topic, Partition: part, Offset: v})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Topic != out[j].Topic {
			return out[i].Topic < out[j].Topic
		}
		return out[i].Partition < out[j].Partition
	})
	return g.Generation, out
}

// TopicPartitions returns the partition count of a topic (0 if unknown).
func (f *FSM) TopicPartitions(topic string) int32 {
	f.mu.RLock()
	defer f.mu.RUnlock()
	if t, ok := f.s.Topics[topic]; ok {
		return t.NumPartitions
	}
	return 0
}

func splitPartKey(k string) (string, int32, bool) {
	for i := len(k) - 1; i >= 0; i-- {
		if k[i] == '/' {
			n := int32(0)
			if i == len(k)-1 {
				return "", 0, false
			}
			for _, ch := range k[i+1:] {
				if ch < '0' || ch > '9' {
					return "", 0, false
				}
				n = n*10 + int32(ch-'0')
			}
			return k[:i], n, true
		}
	}
	return "", 0, false
}
