package storage

import (
	"path/filepath"
	"reflect"
	"testing"
)

func TestEpochCacheLookups(t *testing.T) {
	path := filepath.Join(t.TempDir(), "epochs")
	c, err := OpenEpochCache(path)
	if err != nil {
		t.Fatal(err)
	}
	if e, o := c.EndOffsetFor(0, 10); e != -1 || o != -1 {
		t.Fatalf("empty cache: %d %d", e, o)
	}
	// epoch 1 covers [0,100), epoch 3 covers [100,250), epoch 4 covers [250, LEO)
	_ = c.Assign(1, 0)
	_ = c.Assign(1, 50) // same epoch: ignored
	_ = c.Assign(3, 100)
	_ = c.Assign(4, 250)
	_ = c.Assign(2, 300) // older epoch: ignored
	cases := []struct {
		req       int32
		wantEpoch int32
		wantEnd   int64
	}{
		{0, -1, -1},
		{1, 1, 100},
		{2, 1, 100}, // unknown epoch 2 -> largest epoch <= 2 is 1
		{3, 3, 250},
		{4, 4, 400},
		{9, 4, 400},
	}
	for _, tc := range cases {
		e, o := c.EndOffsetFor(tc.req, 400)
		if e != tc.wantEpoch || o != tc.wantEnd {
			t.Errorf("EndOffsetFor(%d) = (%d,%d), want (%d,%d)", tc.req, e, o, tc.wantEpoch, tc.wantEnd)
		}
	}
	if c.LatestEpoch() != 4 {
		t.Fatal("latest epoch")
	}

	// Persistence.
	c2, err := OpenEpochCache(path)
	if err != nil || !reflect.DeepEqual(c2.Entries(), c.Entries()) {
		t.Fatalf("reload: %v %v", c2.Entries(), err)
	}

	if got := c.EntriesInRange(120, 260); !reflect.DeepEqual(got, []EpochEntry{{3, 120}, {4, 250}}) {
		t.Fatalf("EntriesInRange = %v", got)
	}

	_ = c.TruncateFromEnd(250)
	if c.LatestEpoch() != 3 {
		t.Fatalf("after TruncateFromEnd latest = %d", c.LatestEpoch())
	}
	_ = c.TruncateFromStart(120)
	if got := c.Entries(); !reflect.DeepEqual(got, []EpochEntry{{3, 120}}) {
		t.Fatalf("after TruncateFromStart: %v", got)
	}
}

func TestEpochCacheRejectsGarbage(t *testing.T) {
	path := filepath.Join(t.TempDir(), "epochs")
	_ = writeFileAtomic(path, []byte("0\n2\n1 0\n"))
	if _, err := OpenEpochCache(path); err == nil {
		t.Fatal("count mismatch should fail")
	}
}
