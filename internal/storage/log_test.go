package storage

import (
	"errors"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"testing"
	"time"

	"tierlog/internal/failpoint"
)

// mkBatch builds a batch of n records whose values encode a tag.
func mkBatch(t testing.TB, n int, tag string) []byte {
	t.Helper()
	recs := make([]Record, n)
	for i := range recs {
		recs[i] = Record{Timestamp: int64(1000 + i), Key: []byte(fmt.Sprintf("k%d", i)), Value: []byte(fmt.Sprintf("%s-%d", tag, i))}
	}
	b, err := EncodeBatch(recs)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func openLog(t testing.TB, dir string, opts Options) *Log {
	t.Helper()
	l, _, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	return l
}

// readAll returns every record offset readable from start up to maxOffset.
func readOffsets(t testing.TB, l *Log, start, maxOffset int64) []int64 {
	t.Helper()
	var out []int64
	off := start
	for {
		data, err := l.Read(off, 300, maxOffset)
		if err != nil {
			t.Fatalf("read %d: %v", off, err)
		}
		if len(data) == 0 {
			return out
		}
		bs, err := SplitBatches(data)
		if err != nil {
			t.Fatal(err)
		}
		for _, b := range bs {
			recs, err := b.Records()
			if err != nil {
				t.Fatal(err)
			}
			for _, r := range recs {
				if r.Offset >= off {
					out = append(out, r.Offset)
				}
			}
			off = b.NextOffset()
		}
	}
}

func TestAppendReadAcrossSegments(t *testing.T) {
	dir := t.TempDir()
	l := openLog(t, dir, Options{SegmentBytes: 1024, IndexIntervalBytes: 128})
	defer l.Close()
	total := 0
	for i := 0; i < 60; i++ {
		n := 1 + i%4
		info, err := l.AppendAsLeader(mkBatch(t, n, "b"), 1)
		if err != nil {
			t.Fatal(err)
		}
		if info.FirstOffset != int64(total) || info.LastOffset != int64(total+n-1) {
			t.Fatalf("append %d: got %+v, total %d", i, info, total)
		}
		total += n
	}
	if l.LogEndOffset() != int64(total) {
		t.Fatalf("LEO = %d, want %d", l.LogEndOffset(), total)
	}
	if len(l.Segments()) < 3 {
		t.Fatalf("expected several segments, got %d", len(l.Segments()))
	}
	got := readOffsets(t, l, 0, int64(total))
	if len(got) != total {
		t.Fatalf("read %d records, want %d", len(got), total)
	}
	for i, o := range got {
		if o != int64(i) {
			t.Fatalf("offset %d at position %d", o, i)
		}
	}
	// Every starting offset returns a batch containing it.
	for off := int64(0); off < int64(total); off++ {
		data, err := l.Read(off, 1, int64(total))
		if err != nil {
			t.Fatal(err)
		}
		b := Batch(data)
		if bs, _ := SplitBatches(data); len(bs) != 1 {
			t.Fatalf("maxBytes=1 should still return exactly one batch, got %d", len(bs))
		}
		if b.BaseOffset() > off || b.LastOffset() < off {
			t.Fatalf("read(%d) returned batch [%d,%d]", off, b.BaseOffset(), b.LastOffset())
		}
	}
}

func TestReadRespectsMaxOffsetAndRanges(t *testing.T) {
	l := openLog(t, t.TempDir(), Options{})
	defer l.Close()
	for i := 0; i < 5; i++ {
		_, _ = l.AppendAsLeader(mkBatch(t, 2, "x"), 0) // offsets 0..9
	}
	// HW at 6 -> only batches ending before 6 are visible.
	got := readOffsets(t, l, 0, 6)
	if len(got) != 6 || got[5] != 5 {
		t.Fatalf("visible below HW: %v", got)
	}
	if data, err := l.Read(6, 1000, 6); err != nil || data != nil {
		t.Fatalf("read at HW should be empty: %v %v", data, err)
	}
	if data, err := l.Read(10, 1000, 10); err != nil || data != nil {
		t.Fatalf("read at LEO should be empty: %v %v", data, err)
	}
	if _, err := l.Read(11, 1000, 20); !errors.Is(err, ErrOffsetOutOfRange) {
		t.Fatalf("beyond LEO: %v", err)
	}
}

func TestLeaderAppendRejectsBadCRCAtomically(t *testing.T) {
	l := openLog(t, t.TempDir(), Options{})
	defer l.Close()
	good := mkBatch(t, 1, "g")
	bad := mkBatch(t, 1, "b")
	bad[len(bad)-1] ^= 1
	req := append(append([]byte{}, good...), bad...)
	if _, err := l.AppendAsLeader(req, 0); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("got %v", err)
	}
	if l.LogEndOffset() != 0 {
		t.Fatal("nothing must be written when any batch is bad")
	}
}

func TestReopenKeepsStateAndHW(t *testing.T) {
	dir := t.TempDir()
	l := openLog(t, dir, Options{SegmentBytes: 2048})
	for i := 0; i < 40; i++ {
		_, _ = l.AppendAsLeader(mkBatch(t, 3, "r"), int32(i/10))
	}
	l.SetHighWatermark(100)
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	l2, info, err := Open(dir, Options{SegmentBytes: 2048})
	if err != nil {
		t.Fatal(err)
	}
	defer l2.Close()
	if info.TruncatedBytes != 0 || info.SegmentsDropped != 0 {
		t.Fatalf("clean reopen repaired something: %+v", info)
	}
	if l2.LogEndOffset() != 120 || l2.HighWatermark() != 100 || l2.LatestEpoch() != 3 {
		t.Fatalf("LEO=%d HW=%d epoch=%d", l2.LogEndOffset(), l2.HighWatermark(), l2.LatestEpoch())
	}
	if got := readOffsets(t, l2, 0, 120); len(got) != 120 {
		t.Fatalf("read %d records after reopen", len(got))
	}
	if _, err := l2.AppendAsLeader(mkBatch(t, 1, "after"), 4); err != nil {
		t.Fatal(err)
	}
}

// TestRecoveryTruncateAtEveryByte writes N batches, then for every possible
// cut point re-opens a copy of the log truncated there and checks that exactly
// the complete batches survive.
func TestRecoveryTruncateAtEveryByte(t *testing.T) {
	src := t.TempDir()
	l := openLog(t, src, Options{IndexIntervalBytes: 64})
	var ends []int64 // file position after each batch
	var nexts []int64
	pos := int64(0)
	for i := 0; i < 12; i++ {
		b := mkBatch(t, 1+i%3, "t")
		info, err := l.AppendAsLeader(b, int32(i/4))
		if err != nil {
			t.Fatal(err)
		}
		pos += int64(len(b))
		ends = append(ends, pos)
		nexts = append(nexts, info.LastOffset+1)
	}
	l.Abandon()
	raw, err := os.ReadFile(filepath.Join(src, segmentFileName(0, logExt)))
	if err != nil {
		t.Fatal(err)
	}
	if int64(len(raw)) != pos {
		t.Fatalf("file size %d, expected %d", len(raw), pos)
	}
	// Full sweep by default; with -short, only cut points near batch
	// boundaries and inside the header (fsync is slow on Windows).
	nearBoundary := func(cut int) bool {
		for _, e := range append([]int64{0}, ends...) {
			if d := int64(cut) - e; d >= -2 && d <= LogOverhead+2 {
				return true
			}
		}
		return false
	}
	for cut := 0; cut <= len(raw); cut++ {
		if testing.Short() && !nearBoundary(cut) {
			continue
		}
		wantLEO := int64(0)
		wantSize := int64(0)
		for i, e := range ends {
			if e <= int64(cut) {
				wantLEO, wantSize = nexts[i], e
			}
		}
		dir := filepath.Join(t.TempDir(), "cut")
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, segmentFileName(0, logExt)), raw[:cut], 0o644); err != nil {
			t.Fatal(err)
		}
		// Copy the epoch checkpoint too: it must be trimmed to the new LEO.
		eb, _ := os.ReadFile(filepath.Join(src, epochCacheFile))
		_ = os.WriteFile(filepath.Join(dir, epochCacheFile), eb, 0o644)

		r, info, err := Open(dir, Options{IndexIntervalBytes: 64})
		if err != nil {
			t.Fatalf("cut %d: %v", cut, err)
		}
		if r.LogEndOffset() != wantLEO {
			t.Fatalf("cut %d: LEO %d, want %d", cut, r.LogEndOffset(), wantLEO)
		}
		if info.TruncatedBytes != int64(cut)-wantSize {
			t.Fatalf("cut %d: truncated %d, want %d", cut, info.TruncatedBytes, int64(cut)-wantSize)
		}
		if got := readOffsets(t, r, 0, wantLEO); int64(len(got)) != wantLEO {
			t.Fatalf("cut %d: readable %d records, want %d", cut, len(got), wantLEO)
		}
		wantEnd := wantLEO
		if wantLEO == 0 {
			wantEnd = -1 // no batches left, so no epochs either
		}
		if _, e := r.EndOffsetForEpoch(100); e != wantEnd {
			t.Fatalf("cut %d: latest epoch ends at %d, want %d", cut, e, wantEnd)
		}
		// The repaired log must accept new appends right after the good prefix.
		info2, err := r.AppendAsLeader(mkBatch(t, 1, "new"), 9)
		if err != nil || info2.FirstOffset != wantLEO {
			t.Fatalf("cut %d: append after recovery: %+v %v", cut, info2, err)
		}
		r.Abandon()
	}
}

func TestRecoveryCorruptionDropsLaterSegments(t *testing.T) {
	dir := t.TempDir()
	opts := Options{SegmentBytes: 600}
	l := openLog(t, dir, opts)
	for i := 0; i < 30; i++ {
		_, _ = l.AppendAsLeader(mkBatch(t, 2, "c"), 0)
	}
	segs := l.Segments()
	if len(segs) < 4 {
		t.Fatalf("want >= 4 segments, got %d", len(segs))
	}
	l.Abandon()
	// Remove the recovery checkpoint so every segment is verified, then flip a
	// byte inside the second segment.
	_ = os.Remove(filepath.Join(dir, recoveryPointFile))
	victim := segs[1]
	path := filepath.Join(dir, segmentFileName(victim.BaseOffset, logExt))
	raw, _ := os.ReadFile(path)
	raw[len(raw)/2] ^= 0xFF
	_ = os.WriteFile(path, raw, 0o644)

	r, info, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if info.SegmentsDropped != len(segs)-2 {
		t.Fatalf("dropped %d segments, want %d (info %+v)", info.SegmentsDropped, len(segs)-2, info)
	}
	leo := r.LogEndOffset()
	if leo <= victim.BaseOffset || leo >= victim.NextOffset {
		t.Fatalf("LEO %d should fall inside the corrupted segment [%d,%d)", leo, victim.BaseOffset, victim.NextOffset)
	}
	if got := readOffsets(t, r, 0, leo); int64(len(got)) != leo {
		t.Fatalf("readable %d of %d", len(got), leo)
	}
}

func TestTrustedSegmentWithBadIndexIsRebuilt(t *testing.T) {
	dir := t.TempDir()
	opts := Options{SegmentBytes: 800, IndexIntervalBytes: 64}
	l := openLog(t, dir, opts)
	for i := 0; i < 30; i++ {
		_, _ = l.AppendAsLeader(mkBatch(t, 2, "i"), 0)
	}
	segs := l.Segments()
	_ = l.Close()
	// Garbage index for the first (trusted, sealed) segment.
	_ = os.WriteFile(filepath.Join(dir, segmentFileName(segs[0].BaseOffset, indexExt)), []byte{1, 2, 3}, 0o644)
	r := openLog(t, dir, opts)
	defer r.Close()
	if got := readOffsets(t, r, 0, r.LogEndOffset()); int64(len(got)) != r.LogEndOffset() || r.LogEndOffset() != 60 {
		t.Fatalf("read %d records, LEO %d", len(got), r.LogEndOffset())
	}
}

func TestTruncateTo(t *testing.T) {
	dir := t.TempDir()
	l := openLog(t, dir, Options{SegmentBytes: 500})
	defer l.Close()
	for i := 0; i < 20; i++ {
		_, _ = l.AppendAsLeader(mkBatch(t, 3, "x"), int32(i/5)) // epochs 0..3, 60 records
	}
	l.SetHighWatermark(60)
	// Truncate in the middle of a batch: the whole batch goes (30 is in batch [30,32], 31 is mid-batch).
	if _, err := l.TruncateTo(31); err != nil {
		t.Fatal(err)
	}
	if l.LogEndOffset() != 30 || l.HighWatermark() != 30 {
		t.Fatalf("LEO=%d HW=%d", l.LogEndOffset(), l.HighWatermark())
	}
	if l.LatestEpoch() != 1 {
		t.Fatalf("epoch after truncate = %d", l.LatestEpoch())
	}
	info, err := l.AppendAsLeader(mkBatch(t, 1, "y"), 5)
	if err != nil || info.FirstOffset != 30 {
		t.Fatalf("append after truncate: %+v %v", info, err)
	}
	if got := readOffsets(t, l, 0, 31); len(got) != 31 {
		t.Fatalf("read %d", len(got))
	}
	// Survives reopen.
	_ = l.Close()
	l2 := openLog(t, dir, Options{SegmentBytes: 500})
	defer l2.Close()
	if l2.LogEndOffset() != 31 || l2.LatestEpoch() != 5 {
		t.Fatalf("after reopen LEO=%d epoch=%d", l2.LogEndOffset(), l2.LatestEpoch())
	}
}

func TestFollowerAppend(t *testing.T) {
	leader := openLog(t, t.TempDir(), Options{})
	defer leader.Close()
	follower := openLog(t, t.TempDir(), Options{})
	defer follower.Close()
	for i := 0; i < 6; i++ {
		_, _ = leader.AppendAsLeader(mkBatch(t, 2, "f"), int32(1+i/3))
	}
	data, _ := leader.Read(0, 1<<20, leader.LogEndOffset())
	if _, err := follower.AppendAsFollower(data); err != nil {
		t.Fatal(err)
	}
	if follower.LogEndOffset() != 12 {
		t.Fatalf("follower LEO %d", follower.LogEndOffset())
	}
	if e, o := follower.EndOffsetForEpoch(1); e != 1 || o != 6 {
		t.Fatalf("follower epoch 1 ends at (%d,%d)", e, o)
	}
	// A gap must be refused.
	more, _ := leader.AppendAsLeader(mkBatch(t, 1, "g"), 2)
	_ = more
	again, _ := leader.AppendAsLeader(mkBatch(t, 1, "h"), 2)
	gap, _ := leader.Read(again.FirstOffset, 1<<20, leader.LogEndOffset())
	if _, err := follower.AppendAsFollower(gap); !errors.Is(err, ErrNonContiguous) {
		t.Fatalf("gap: %v", err)
	}
}

func TestTruncateFullyAndStartAt(t *testing.T) {
	dir := t.TempDir()
	l := openLog(t, dir, Options{})
	_, _ = l.AppendAsLeader(mkBatch(t, 5, "old"), 0)
	if err := l.TruncateFullyAndStartAt(1000, []EpochEntry{{Epoch: 3, StartOffset: 900}}); err != nil {
		t.Fatal(err)
	}
	if l.LogEndOffset() != 1000 || l.LocalStartOffset() != 1000 || l.HighWatermark() != 1000 {
		t.Fatalf("LEO=%d local=%d HW=%d", l.LogEndOffset(), l.LocalStartOffset(), l.HighWatermark())
	}
	if _, err := l.Read(5, 100, 2000); !errors.Is(err, ErrBelowLocalStart) {
		t.Fatalf("read below local start: %v", err)
	}
	b := mkBatch(t, 2, "new")
	Batch(b).SetBaseOffset(1000)
	Batch(b).SetLeaderEpoch(4)
	if _, err := l.AppendAsFollower(b); err != nil {
		t.Fatal(err)
	}
	_ = l.Close()
	l2 := openLog(t, dir, Options{})
	defer l2.Close()
	if l2.LocalStartOffset() != 1000 || l2.LogEndOffset() != 1002 {
		t.Fatalf("after reopen local=%d LEO=%d", l2.LocalStartOffset(), l2.LogEndOffset())
	}
	if e, o := l2.EndOffsetForEpoch(3); e != 3 || o != 1000 {
		t.Fatalf("seeded epoch 3 ends at (%d,%d)", e, o)
	}
}

func TestDeleteOldestSegment(t *testing.T) {
	l := openLog(t, t.TempDir(), Options{SegmentBytes: 400})
	defer l.Close()
	for i := 0; i < 20; i++ {
		_, _ = l.AppendAsLeader(mkBatch(t, 2, "d"), 0)
	}
	segs := l.Segments()
	if err := l.DeleteOldestSegment(segs[1].BaseOffset); err == nil {
		t.Fatal("deleting a non-oldest segment must fail")
	}
	if err := l.DeleteOldestSegment(segs[0].BaseOffset); err != nil {
		t.Fatal(err)
	}
	if l.LocalStartOffset() != segs[1].BaseOffset {
		t.Fatalf("local start %d", l.LocalStartOffset())
	}
	l.SetRemoteLogStart(0)
	if l.LogStartOffset() != 0 {
		t.Fatal("log start should include remote data")
	}
	if _, err := l.Read(0, 100, 100); !errors.Is(err, ErrBelowLocalStart) {
		t.Fatalf("read of deleted range: %v", err)
	}
	for len(l.Segments()) > 1 {
		if err := l.DeleteOldestSegment(l.Segments()[0].BaseOffset); err != nil {
			t.Fatal(err)
		}
	}
	if err := l.DeleteOldestSegment(l.Segments()[0].BaseOffset); !errors.Is(err, ErrActiveSegment) {
		t.Fatalf("active segment: %v", err)
	}
	if _, _, err := l.SegmentData(l.Segments()[0].BaseOffset); !errors.Is(err, ErrActiveSegment) {
		t.Fatalf("SegmentData(active): %v", err)
	}
}

func TestSegmentDataMatchesFile(t *testing.T) {
	l := openLog(t, t.TempDir(), Options{SegmentBytes: 500, IndexIntervalBytes: 64})
	defer l.Close()
	for i := 0; i < 20; i++ {
		_, _ = l.AppendAsLeader(mkBatch(t, 2, "s"), 0)
	}
	s := l.Segments()[0]
	logBytes, idx, err := l.SegmentData(s.BaseOffset)
	if err != nil {
		t.Fatal(err)
	}
	if int64(len(logBytes)) != s.Size || len(idx)%indexEntrySize != 0 {
		t.Fatalf("log %d bytes (want %d), index %d bytes", len(logBytes), s.Size, len(idx))
	}
	bs, err := SplitBatches(logBytes)
	if err != nil || bs[0].BaseOffset() != s.BaseOffset || bs[len(bs)-1].NextOffset() != s.NextOffset {
		t.Fatalf("segment content: %v", err)
	}
}

func TestTimeBasedRoll(t *testing.T) {
	now := time.Unix(0, 0)
	clock := func() time.Time { return now }
	l := openLog(t, t.TempDir(), Options{SegmentMaxAge: time.Minute, Now: clock})
	defer l.Close()
	_, _ = l.AppendAsLeader(mkBatch(t, 1, "a"), 0)
	if err := l.MaybeRollByAge(); err != nil || len(l.Segments()) != 1 {
		t.Fatal("rolled too early")
	}
	now = now.Add(2 * time.Minute)
	if err := l.MaybeRollByAge(); err != nil || len(l.Segments()) != 2 {
		t.Fatalf("expected roll, segments=%d", len(l.Segments()))
	}
	// Empty active segment never rolls.
	now = now.Add(time.Hour)
	_ = l.MaybeRollByAge()
	if len(l.Segments()) != 2 {
		t.Fatal("empty segment rolled")
	}
}

// TestRandomizedCrashRecovery appends random batches with random roll sizes,
// "crashes" (abandons without flush) at random moments, chops random bytes off
// the active segment, and checks that the recovered log is a prefix of what
// was written and is self-consistent.
func TestRandomizedCrashRecovery(t *testing.T) {
	rng := rand.New(rand.NewSource(42))
	dir := t.TempDir()
	opts := Options{SegmentBytes: 700, IndexIntervalBytes: 100}
	written := int64(0)
	for round := 0; round < 25; round++ {
		l, _, err := Open(dir, opts)
		if err != nil {
			t.Fatalf("round %d: %v", round, err)
		}
		if leo := l.LogEndOffset(); leo > written {
			t.Fatalf("round %d: LEO %d beyond what was written %d", round, leo, written)
		}
		written = l.LogEndOffset()
		if got := readOffsets(t, l, l.LocalStartOffset(), written); int64(len(got)) != written {
			t.Fatalf("round %d: %d readable of %d", round, len(got), written)
		}
		for i, n := 0, rng.Intn(15); i < n; i++ {
			info, err := l.AppendAsLeader(mkBatch(t, 1+rng.Intn(4), "z"), int32(round))
			if err != nil {
				t.Fatal(err)
			}
			written = info.LastOffset + 1
		}
		if rng.Intn(2) == 0 {
			_ = l.Flush()
		}
		segs := l.Segments()
		l.Abandon()
		// Chop the tail of the active segment.
		active := filepath.Join(dir, segmentFileName(segs[len(segs)-1].BaseOffset, logExt))
		if st, err := os.Stat(active); err == nil && st.Size() > 0 && rng.Intn(2) == 0 {
			_ = os.Truncate(active, st.Size()-int64(rng.Intn(int(st.Size()))))
		}
	}
}

// TestCrashLoseUnflushedTruncatesToLastFsync arms the crash-lose-unflushed
// failpoint action and checks that --flush-every-write is what decides
// whether writes made since the last fsync survive a simulated power loss.
// SegmentBytes is large enough that none of the small test batches ever
// roll the active segment (a roll also advances recoveryPoint, which would
// confound the result), and nothing in this test calls Flush or runs a
// background flush ticker, so recoveryPoint can only move the way the code
// under test moves it.
func TestCrashLoseUnflushedTruncatesToLastFsync(t *testing.T) {
	for _, flushEveryWrite := range []bool{false, true} {
		t.Run(fmt.Sprintf("flushEveryWrite=%v", flushEveryWrite), func(t *testing.T) {
			dir := t.TempDir()
			fp := failpoint.New()
			fp.OnCrash = func(string) {} // the test process must not actually exit
			l := openLog(t, dir, Options{SegmentBytes: 1 << 20, FlushEveryWrite: flushEveryWrite, Failpoints: fp})

			// Four ordinary appends; each is individually fsynced when
			// FlushEveryWrite is on, and must advance recoveryPoint to prove it.
			for i := 0; i < 4; i++ {
				if _, err := l.AppendAsLeader(mkBatch(t, 1, "ok"), 0); err != nil {
					t.Fatal(err)
				}
				if flushEveryWrite {
					if l.recoveryPoint != l.LogEndOffset() {
						t.Fatalf("FlushEveryWrite did not advance recoveryPoint: recoveryPoint=%d LEO=%d", l.recoveryPoint, l.LogEndOffset())
					}
				} else if l.recoveryPoint != 0 {
					t.Fatalf("recoveryPoint advanced without a flush: %d", l.recoveryPoint)
				}
			}
			survivingLEO := l.LogEndOffset()

			// The next append crashes right after its bytes are written, before fsync.
			_ = fp.Enable(failpoint.StorageAfterAppendBeforeFsync, "1*crash-lose-unflushed")
			if _, err := l.AppendAsLeader(mkBatch(t, 1, "doomed"), 0); !errors.Is(err, failpoint.ErrCrashed) {
				t.Fatalf("expected a simulated crash, got %v", err)
			}
			l.Abandon()

			// Simulate the process restarting: reopen from disk.
			l2, _, err := Open(dir, Options{SegmentBytes: 1 << 20, FlushEveryWrite: flushEveryWrite})
			if err != nil {
				t.Fatal(err)
			}
			defer l2.Close()

			wantLEO := int64(0)
			if flushEveryWrite {
				wantLEO = survivingLEO
			}
			if l2.LogEndOffset() != wantLEO {
				t.Fatalf("flushEveryWrite=%v: LEO after restart = %d, want %d", flushEveryWrite, l2.LogEndOffset(), wantLEO)
			}
		})
	}
}
