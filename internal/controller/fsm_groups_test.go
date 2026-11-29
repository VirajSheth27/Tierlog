package controller

import (
	"testing"

	pb "tierlog/gen/tierlog/v1"
)

func TestGroupGenerationFencesCommits(t *testing.T) {
	a := &applier{t: t, f: NewFSM()}
	bump := func() int32 {
		return a.apply(&Command{Type: CmdBumpGroup, BumpGroup: &BumpGroupCmd{Group: "g"}}).Generation
	}
	commit := func(gen int32, off int64) pb.ErrorCode {
		return a.apply(&Command{Type: CmdCommitGroup, CommitGroup: &CommitGroupCmd{Group: "g", Generation: gen,
			Offsets: map[string]int64{partKey("t", 0): off}}}).Code
	}
	if g := bump(); g != 1 {
		t.Fatalf("first generation %d", g)
	}
	if c := commit(1, 10); c != pb.ErrorCode_NONE {
		t.Fatalf("commit gen 1: %v", c)
	}
	bump() // rebalance: generation 2
	if c := commit(1, 99); c != pb.ErrorCode_ILLEGAL_GENERATION {
		t.Fatalf("stale member commit must be fenced, got %v", c)
	}
	if c := commit(2, 20); c != pb.ErrorCode_NONE {
		t.Fatalf("commit gen 2: %v", c)
	}
	if c := commit(-1, 25); c != pb.ErrorCode_NONE { // manually assigned consumer
		t.Fatalf("manual commit: %v", c)
	}
	gen, offs := a.f.GroupInfo("g")
	if gen != 2 || len(offs) != 1 || offs[0].Offset != 25 || offs[0].Topic != "t" {
		t.Fatalf("group info: gen=%d offs=%v", gen, offs)
	}
	if topic, p, ok := splitPartKey("my/topic/3"); !ok || topic != "my/topic" || p != 3 {
		t.Fatal("splitPartKey")
	}
}
