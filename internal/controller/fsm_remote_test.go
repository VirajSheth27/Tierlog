package controller

import (
	"testing"

	pb "tierlog/gen/tierlog/v1"
)

func TestCommitRemoteSegmentRules(t *testing.T) {
	a := &applier{t: t, f: NewFSM()}
	register(a, 1, 2, 3)
	a.apply(&Command{Type: CmdCreateTopic, CreateTopic: &TopicRec{Name: "t", NumPartitions: 1, ReplicationFactor: 3, MinISR: 2}})
	p, _ := a.f.Partition("t", 0)
	leader := p.Leader
	commit := func(broker, epoch int32, base, end int64, key string) pb.ErrorCode {
		return a.apply(&Command{Type: CmdCommitRemoteSegment, CommitRemote: &CommitRemoteCmd{
			Topic: "t", Partition: 0, BrokerID: broker, LeaderEpoch: epoch,
			Segment: RemoteSegRec{Base: base, End: end, Key: key, Size: 100}}}).Code
	}
	if c := commit(leader, 0, 0, 99, "k1"); c != pb.ErrorCode_NONE {
		t.Fatalf("first commit: %v", c)
	}
	if c := commit(leader, 0, 0, 99, "k1-retry"); c != pb.ErrorCode_ALREADY_COMMITTED {
		t.Fatalf("retry of the same range must be ALREADY_COMMITTED, got %v", c)
	}
	if c := commit(leader, 0, 150, 199, "gap"); c != pb.ErrorCode_INVALID_REQUEST {
		t.Fatalf("gap: %v", c)
	}
	if c := commit(leader, 0, 50, 80, "inside"); c != pb.ErrorCode_INVALID_REQUEST {
		t.Fatalf("range already covered: %v", c)
	}
	follower := p.Replicas[1]
	if c := commit(follower, 0, 100, 199, "k2"); c != pb.ErrorCode_NOT_LEADER {
		t.Fatalf("follower commit: %v", c)
	}
	if c := commit(leader, 5, 100, 199, "k2"); c != pb.ErrorCode_FENCED_LEADER_EPOCH {
		t.Fatalf("stale epoch: %v", c)
	}
	if c := commit(leader, 0, 90, 199, "k2"); c != pb.ErrorCode_NONE { // overlapping extension is fine
		t.Fatalf("overlapping extension: %v", c)
	}
	st, _ := a.f.Partition("t", 0)
	pp := partitionToProto(st)
	if pp.RemoteLogStartOffset != 0 || pp.RemoteEndOffset != 199 {
		t.Fatalf("remote range [%d,%d]", pp.RemoteLogStartOffset, pp.RemoteEndOffset)
	}

	// Retention: mark the first segment deleting -> log start moves, then remove.
	a.apply(&Command{Type: CmdMarkRemoteDeleting, RemoteKeys: &RemoteKeysCmd{Topic: "t", Partition: 0, Keys: []string{"k1"}}})
	st, _ = a.f.Partition("t", 0)
	pp = partitionToProto(st)
	if pp.LogStartOffset != 100 || pp.RemoteLogStartOffset != 100 || pp.RemoteEndOffset != 199 {
		t.Fatalf("after mark deleting: start=%d remote=[%d,%d]", pp.LogStartOffset, pp.RemoteLogStartOffset, pp.RemoteEndOffset)
	}
	a.apply(&Command{Type: CmdRemoveRemote, RemoteKeys: &RemoteKeysCmd{Topic: "t", Partition: 0, Keys: []string{"k1", "k2"}}})
	segs, _ := a.f.RemoteSegments("t", 0)
	if len(segs) != 1 || segs[0].ObjectKey != "k2" {
		t.Fatalf("remove must only drop segments marked deleting: %v", segs)
	}
}
