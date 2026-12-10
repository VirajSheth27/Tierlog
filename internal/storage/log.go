package storage

import (
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"tierlog/internal/failpoint"
)

// Errors returned by Log.
var (
	// ErrOffsetOutOfRange: the offset is beyond the log end.
	ErrOffsetOutOfRange = errors.New("storage: offset out of range")
	// ErrBelowLocalStart: the offset is older than the oldest local segment
	// (it may be in object storage).
	ErrBelowLocalStart = errors.New("storage: offset below local log start")
	// ErrNonContiguous: a follower append does not start at the log end.
	ErrNonContiguous = errors.New("storage: non-contiguous append")
	// ErrClosed: the log has been closed.
	ErrClosed = errors.New("storage: log closed")
	// ErrActiveSegment: the active segment cannot be deleted.
	ErrActiveSegment = errors.New("storage: cannot delete the active segment")
)

const (
	recoveryPointFile = "recovery-point-checkpoint"
	highWatermarkFile = "high-watermark-checkpoint"
	epochCacheFile    = "leader-epoch-checkpoint"
)

// Options configures a Log.
type Options struct {
	SegmentBytes       int64
	SegmentMaxAge      time.Duration // 0 = no time-based roll
	IndexIntervalBytes int
	FlushEveryWrite    bool
	Failpoints         *failpoint.Registry
	Logger             *slog.Logger
	Now                func() time.Time
}

func (o *Options) defaults() {
	if o.SegmentBytes <= 0 {
		o.SegmentBytes = 1 << 20
	}
	if o.IndexIntervalBytes <= 0 {
		o.IndexIntervalBytes = 4096
	}
	if o.Now == nil {
		o.Now = time.Now
	}
	if o.Logger == nil {
		o.Logger = slog.New(slog.DiscardHandler)
	}
}

// RecoveryInfo reports what Open had to repair.
type RecoveryInfo struct {
	SegmentsRecovered int
	TruncatedBytes    int64
	SegmentsDropped   int // segments after a corruption point that were deleted
}

// AppendInfo describes an append.
type AppendInfo struct {
	FirstOffset int64
	LastOffset  int64
	NumRecords  int
	Bytes       int
}

// SegmentInfo is a snapshot of one segment's metadata.
type SegmentInfo struct {
	BaseOffset   int64
	NextOffset   int64 // offset after the last batch
	Size         int64
	MaxTimestamp int64 // unix ms, -1 if empty
	Active       bool
}

// LastOffset is the last offset in the segment (BaseOffset-1 when empty).
func (s SegmentInfo) LastOffset() int64 { return s.NextOffset - 1 }

// Log is the on-disk log of one partition replica.
//
// Offsets: localStart (oldest local offset) <= HW <= LEO. logStart may be
// lower than localStart when older data lives in object storage.
type Log struct {
	mu       sync.RWMutex
	dir      string
	opts     Options
	segments []*Segment // sorted by base; last is active
	hw       int64
	// remoteStart is the earliest offset available in object storage, -1 if none.
	remoteStart   int64
	recoveryPoint int64
	epochs        *EpochCache
	closed        bool
}

// Open opens (or creates) the log in dir and runs crash recovery.
func Open(dir string, opts Options) (*Log, RecoveryInfo, error) {
	opts.defaults()
	var info RecoveryInfo
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, info, err
	}
	epochs, err := OpenEpochCache(filepath.Join(dir, epochCacheFile))
	if err != nil {
		return nil, info, err
	}
	l := &Log{dir: dir, opts: opts, epochs: epochs, remoteStart: -1}

	bases, err := l.listSegmentFiles()
	if err != nil {
		return nil, info, err
	}
	rp, haveRP := readOffsetCheckpoint(filepath.Join(dir, recoveryPointFile))
	// Segments starting at or after the one containing the recovery point
	// may hold unflushed data and are fully verified.
	recoverFrom := 0
	if haveRP {
		for i, b := range bases {
			if b <= rp {
				recoverFrom = i
			}
		}
	}
	for i, base := range bases {
		mustRecover := !haveRP || i >= recoverFrom
		if n := len(l.segments); n > 0 && l.segments[n-1].next != base {
			// Gap after a truncated segment: everything from here is unusable.
			for _, b := range bases[i:] {
				_ = os.Remove(filepath.Join(dir, segmentFileName(b, logExt)))
				_ = os.Remove(filepath.Join(dir, segmentFileName(b, indexExt)))
				info.SegmentsDropped++
			}
			break
		}
		seg, truncated, err := openSegment(dir, base, opts.IndexIntervalBytes, mustRecover)
		if err != nil {
			l.closeSegments()
			return nil, info, fmt.Errorf("open segment %d: %w", base, err)
		}
		if mustRecover {
			info.SegmentsRecovered++
		}
		info.TruncatedBytes += truncated
		l.segments = append(l.segments, seg)
	}
	if len(l.segments) == 0 {
		seg, err := createSegment(dir, 0, opts.IndexIntervalBytes, opts.Now())
		if err != nil {
			return nil, info, err
		}
		l.segments = append(l.segments, seg)
	}
	for _, s := range l.segments[:len(l.segments)-1] {
		s.sealed = true
	}
	leo := l.leoLocked()
	if err := epochs.TruncateFromEnd(leo); err != nil {
		l.closeSegments()
		return nil, info, err
	}
	l.hw, _ = readOffsetCheckpoint(filepath.Join(dir, highWatermarkFile))
	l.hw = clamp(l.hw, l.localStartLocked(), leo)
	l.recoveryPoint = leo
	if err := writeOffsetCheckpoint(filepath.Join(dir, recoveryPointFile), leo); err != nil {
		l.closeSegments()
		return nil, info, err
	}
	if info.TruncatedBytes > 0 || info.SegmentsDropped > 0 {
		opts.Logger.Warn("log recovery truncated data", "dir", dir,
			"truncated_bytes", info.TruncatedBytes, "segments_dropped", info.SegmentsDropped, "log_end_offset", leo)
	}
	return l, info, nil
}

func clamp(v, lo, hi int64) int64 {
	if v < lo {
		return lo
	}
	if v > hi {
		return hi
	}
	return v
}

// listSegmentFiles returns segment base offsets with a .log file, removing
// orphan index files and temp files.
func (l *Log) listSegmentFiles() ([]int64, error) {
	ents, err := os.ReadDir(l.dir)
	if err != nil {
		return nil, err
	}
	logs := map[int64]bool{}
	var indexes []int64
	for _, e := range ents {
		name := e.Name()
		if strings.HasSuffix(name, ".tmp") {
			_ = os.Remove(filepath.Join(l.dir, name))
			continue
		}
		if b, ok := parseSegmentFileName(name, logExt); ok {
			logs[b] = true
		} else if b, ok := parseSegmentFileName(name, indexExt); ok {
			indexes = append(indexes, b)
		}
	}
	for _, b := range indexes {
		if !logs[b] {
			_ = os.Remove(filepath.Join(l.dir, segmentFileName(b, indexExt)))
		}
	}
	bases := make([]int64, 0, len(logs))
	for b := range logs {
		bases = append(bases, b)
	}
	sort.Slice(bases, func(i, j int) bool { return bases[i] < bases[j] })
	return bases, nil
}

func (l *Log) active() *Segment { return l.segments[len(l.segments)-1] }

func (l *Log) leoLocked() int64 { return l.active().next }

func (l *Log) localStartLocked() int64 { return l.segments[0].base }

// Dir returns the log directory.
func (l *Log) Dir() string { return l.dir }

// LogEndOffset is the offset the next appended record will get.
func (l *Log) LogEndOffset() int64 {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.leoLocked()
}

// HighWatermark returns the high watermark.
func (l *Log) HighWatermark() int64 {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.hw
}

// SetHighWatermark sets the HW, clamped to [localStart, LEO]. It returns the
// value stored. The HW checkpoint is written on Flush/Close.
func (l *Log) SetHighWatermark(hw int64) int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.hw = clamp(hw, l.localStartLocked(), l.leoLocked())
	return l.hw
}

// LocalStartOffset is the base offset of the oldest local segment.
func (l *Log) LocalStartOffset() int64 {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.localStartLocked()
}

// LogStartOffset is the earliest readable offset, local or remote.
func (l *Log) LogStartOffset() int64 {
	l.mu.RLock()
	defer l.mu.RUnlock()
	ls := l.localStartLocked()
	if l.remoteStart >= 0 && l.remoteStart < ls {
		return l.remoteStart
	}
	return ls
}

// SetRemoteLogStart records the earliest offset held in object storage
// (-1 = nothing tiered).
func (l *Log) SetRemoteLogStart(offset int64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.remoteStart = offset
}

// LatestEpoch returns the newest leader epoch in the log (-1 if none).
func (l *Log) LatestEpoch() int32 { return l.epochs.LatestEpoch() }

// EndOffsetForEpoch implements the OffsetForLeaderEpoch lookup; see EpochCache.EndOffsetFor.
func (l *Log) EndOffsetForEpoch(epoch int32) (int32, int64) {
	l.mu.RLock()
	leo := l.leoLocked()
	l.mu.RUnlock()
	return l.epochs.EndOffsetFor(epoch, leo)
}

// EpochEntries returns the leader-epoch entries covering [from, to].
func (l *Log) EpochEntries(from, to int64) []EpochEntry { return l.epochs.EntriesInRange(from, to) }

// AppendAsLeader validates the batches in data (CRC included), assigns
// offsets starting at the log end and stamps epoch. data is modified in place.
// Validation happens before anything is written, so a bad batch rejects the
// whole request.
func (l *Log) AppendAsLeader(data []byte, epoch int32) (AppendInfo, error) {
	batches, err := splitAndValidate(data)
	if err != nil {
		return AppendInfo{}, err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return AppendInfo{}, ErrClosed
	}
	next := l.leoLocked()
	for _, b := range batches {
		b.SetBaseOffset(next)
		b.SetLeaderEpoch(epoch)
		next = b.NextOffset()
	}
	return l.appendLocked(batches)
}

// AppendAsFollower appends batches copied from the leader, keeping their
// offsets and epochs. The first batch must start at the log end.
func (l *Log) AppendAsFollower(data []byte) (AppendInfo, error) {
	batches, err := splitAndValidate(data)
	if err != nil {
		return AppendInfo{}, err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return AppendInfo{}, ErrClosed
	}
	next := l.leoLocked()
	for _, b := range batches {
		if b.BaseOffset() != next {
			return AppendInfo{}, fmt.Errorf("%w: batch base %d, log end %d", ErrNonContiguous, b.BaseOffset(), next)
		}
		next = b.NextOffset()
	}
	return l.appendLocked(batches)
}

func splitAndValidate(data []byte) ([]Batch, error) {
	batches, err := SplitBatches(data)
	if err != nil {
		return nil, err
	}
	if len(batches) == 0 {
		return nil, fmt.Errorf("%w: no batches", ErrInvalidBatch)
	}
	for _, b := range batches {
		if err := b.Validate(); err != nil {
			return nil, err
		}
	}
	return batches, nil
}

func (l *Log) appendLocked(batches []Batch) (AppendInfo, error) {
	info := AppendInfo{FirstOffset: batches[0].BaseOffset()}
	for _, b := range batches {
		if err := l.maybeRollLocked(b); err != nil {
			return info, err
		}
		if err := l.epochs.Assign(b.LeaderEpoch(), b.BaseOffset()); err != nil {
			return info, err
		}
		if err := l.active().append(b); err != nil {
			return info, err
		}
		info.LastOffset = b.LastOffset()
		info.NumRecords += int(b.RecordCount())
		info.Bytes += len(b)
	}
	if err := l.opts.Failpoints.InjectCrash(failpoint.StorageAfterAppendBeforeFsync, func() {
		if _, tErr := l.truncateToLocked(l.recoveryPoint); tErr != nil {
			l.opts.Logger.Warn("crash-lose-unflushed: truncate to recovery point failed", "err", tErr)
		}
	}); errors.Is(err, failpoint.ErrCrashed) {
		return info, err
	}
	if l.opts.FlushEveryWrite {
		if err := l.flushLocked(); err != nil {
			return info, err
		}
	}
	return info, nil
}

// maybeRollLocked starts a new segment if the next batch would not fit, or
// the active segment is too old.
func (l *Log) maybeRollLocked(next Batch) error {
	a := l.active()
	if a.size == 0 {
		return nil
	}
	full := a.size+int64(len(next)) > l.opts.SegmentBytes || !a.canFit(next)
	if full || l.tooOldLocked(a) {
		return l.rollLocked()
	}
	return nil
}

func (l *Log) tooOldLocked(a *Segment) bool {
	return l.opts.SegmentMaxAge > 0 && l.opts.Now().Sub(a.created) >= l.opts.SegmentMaxAge
}

func (l *Log) rollLocked() error {
	a := l.active()
	if err := a.seal(); err != nil {
		return err
	}
	seg, err := createSegment(l.dir, a.next, l.opts.IndexIntervalBytes, l.opts.Now())
	if err != nil {
		return err
	}
	l.segments = append(l.segments, seg)
	// Everything before the new segment has been fsynced.
	l.recoveryPoint = seg.base
	return writeOffsetCheckpoint(filepath.Join(l.dir, recoveryPointFile), l.recoveryPoint)
}

// Roll seals the active segment (if it holds data) and starts a new one.
func (l *Log) Roll() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return ErrClosed
	}
	if l.active().size == 0 {
		return nil
	}
	return l.rollLocked()
}

// MaybeRollByAge rolls the active segment if it is non-empty and older than
// SegmentMaxAge, so idle partitions still produce closed segments to tier.
func (l *Log) MaybeRollByAge() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return ErrClosed
	}
	if a := l.active(); a.size > 0 && l.tooOldLocked(a) {
		return l.rollLocked()
	}
	return nil
}

// Read returns whole batches starting at the batch that contains offset, up
// to maxBytes (at least one batch is returned if available), never including
// a batch whose last offset is >= maxOffset. Consumers pass the HW as
// maxOffset; followers pass the LEO.
func (l *Log) Read(offset int64, maxBytes int, maxOffset int64) ([]byte, error) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	if l.closed {
		return nil, ErrClosed
	}
	if offset < l.localStartLocked() {
		return nil, fmt.Errorf("%w: offset %d, local start %d", ErrBelowLocalStart, offset, l.localStartLocked())
	}
	leo := l.leoLocked()
	if offset > leo {
		return nil, fmt.Errorf("%w: offset %d, log end %d", ErrOffsetOutOfRange, offset, leo)
	}
	if maxOffset > leo {
		maxOffset = leo
	}
	if offset >= maxOffset {
		return nil, nil
	}
	i := sort.Search(len(l.segments), func(i int) bool { return l.segments[i].base > offset }) - 1
	var out []byte
	for ; i < len(l.segments); i++ {
		seg := l.segments[i]
		if seg.base >= maxOffset {
			break
		}
		remaining := maxBytes - len(out)
		if remaining <= 0 && len(out) > 0 {
			break
		}
		chunk, next, err := seg.read(offset, remaining, maxOffset, len(out) == 0)
		if err != nil {
			return nil, err
		}
		out = append(out, chunk...)
		if next < seg.next {
			// Stopped inside this segment (maxBytes or maxOffset): done.
			break
		}
		offset = seg.next
	}
	return out, nil
}

// OffsetForTimestamp returns the offset of the first local record whose
// timestamp is >= ts, or the log end offset if there is none.
func (l *Log) OffsetForTimestamp(ts int64) (int64, error) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	if l.closed {
		return 0, ErrClosed
	}
	hdr := make([]byte, BatchHeaderSize)
	for _, s := range l.segments {
		if s.maxTS < ts {
			continue
		}
		for pos := int64(0); pos < s.size; {
			b, size, err := s.batchHeaderAt(pos, hdr)
			if err != nil {
				return 0, err
			}
			if b.MaxTimestamp() >= ts {
				buf := make([]byte, size)
				if _, err := s.logF.ReadAt(buf, pos); err != nil {
					return 0, err
				}
				recs, err := Batch(buf).Records()
				if err != nil {
					return 0, err
				}
				for _, r := range recs {
					if r.Timestamp >= ts {
						return r.Offset, nil
					}
				}
			}
			pos += int64(size)
		}
	}
	return l.leoLocked(), nil
}

// TruncateTo removes all records at offsets >= offset (a batch straddling
// offset is removed completely). Used by followers whose log diverged.
func (l *Log) TruncateTo(offset int64) (int64, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return 0, ErrClosed
	}
	return l.truncateToLocked(offset)
}

// truncateToLocked is TruncateTo's body; the caller must already hold l.mu
// (and must not have closed the log). It exists so code that is already
// running under the lock, such as a crash-lose-unflushed failpoint fired
// from inside appendLocked, can truncate without deadlocking on a re-lock.
func (l *Log) truncateToLocked(offset int64) (int64, error) {
	if offset >= l.leoLocked() {
		return 0, nil
	}
	if offset < l.localStartLocked() {
		return 0, fmt.Errorf("%w: truncate to %d below local start %d", ErrBelowLocalStart, offset, l.localStartLocked())
	}
	var removed int64
	for len(l.segments) > 1 && l.active().base >= offset {
		s := l.active()
		removed += s.size
		if err := s.remove(); err != nil {
			return removed, err
		}
		l.segments = l.segments[:len(l.segments)-1]
	}
	n, err := l.active().truncateTo(offset)
	removed += n
	if err != nil {
		return removed, err
	}
	leo := l.leoLocked()
	if err := l.epochs.TruncateFromEnd(leo); err != nil {
		return removed, err
	}
	if l.hw > leo {
		l.hw = leo
	}
	if l.recoveryPoint > leo {
		l.recoveryPoint = leo
	}
	if err := writeOffsetCheckpoint(filepath.Join(l.dir, recoveryPointFile), l.recoveryPoint); err != nil {
		return removed, err
	}
	return removed, writeOffsetCheckpoint(filepath.Join(l.dir, highWatermarkFile), l.hw)
}

// TruncateFullyAndStartAt deletes every local segment and restarts the log
// empty at offset. A new or wiped replica uses this to begin at the leader's
// local start instead of copying tiered history. epochs seeds the epoch cache.
func (l *Log) TruncateFullyAndStartAt(offset int64, epochs []EpochEntry) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return ErrClosed
	}
	for _, s := range l.segments {
		if err := s.remove(); err != nil {
			return err
		}
	}
	l.segments = nil
	seg, err := createSegment(l.dir, offset, l.opts.IndexIntervalBytes, l.opts.Now())
	if err != nil {
		return err
	}
	l.segments = []*Segment{seg}
	if err := l.epochs.Reset(epochs); err != nil {
		return err
	}
	l.hw = offset
	l.recoveryPoint = offset
	if err := writeOffsetCheckpoint(filepath.Join(l.dir, recoveryPointFile), offset); err != nil {
		return err
	}
	return writeOffsetCheckpoint(filepath.Join(l.dir, highWatermarkFile), offset)
}

// Segments returns a snapshot of segment metadata, oldest first.
func (l *Log) Segments() []SegmentInfo {
	l.mu.RLock()
	defer l.mu.RUnlock()
	out := make([]SegmentInfo, len(l.segments))
	for i, s := range l.segments {
		out[i] = SegmentInfo{BaseOffset: s.base, NextOffset: s.next, Size: s.size, MaxTimestamp: s.maxTS,
			Active: i == len(l.segments)-1}
	}
	return out
}

// SegmentData returns the raw .log bytes and the encoded sparse index of a
// sealed segment (used for upload to object storage).
func (l *Log) SegmentData(base int64) (logBytes, indexBytes []byte, err error) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	for i, s := range l.segments {
		if s.base != base {
			continue
		}
		if i == len(l.segments)-1 {
			return nil, nil, ErrActiveSegment
		}
		buf := make([]byte, s.size)
		if _, err := s.logF.ReadAt(buf, 0); err != nil {
			return nil, nil, err
		}
		return buf, s.indexBytes(), nil
	}
	return nil, nil, fmt.Errorf("storage: no segment with base %d", base)
}

// DeleteOldestSegment deletes the oldest local segment if its base is base.
// Segments are only deleted from the front so the log stays contiguous. The
// caller (tiered storage) is responsible for checking that the segment is
// safely recorded in object storage first.
func (l *Log) DeleteOldestSegment(base int64) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return ErrClosed
	}
	if len(l.segments) < 2 {
		return ErrActiveSegment
	}
	s := l.segments[0]
	if s.base != base {
		return fmt.Errorf("storage: oldest segment is %d, not %d", s.base, base)
	}
	if err := s.remove(); err != nil {
		return err
	}
	l.segments = l.segments[1:]
	newStart := l.localStartLocked()
	if l.hw < newStart {
		l.hw = newStart
	}
	// The epoch history is kept: deleted ranges usually live on in object
	// storage, and divergence checks may still need their epochs.
	return nil
}

// Flush fsyncs the active segment and writes the recovery-point and HW checkpoints.
func (l *Log) Flush() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return ErrClosed
	}
	return l.flushLocked()
}

func (l *Log) flushLocked() error {
	if err := l.active().flush(); err != nil {
		return err
	}
	l.recoveryPoint = l.leoLocked()
	if err := writeOffsetCheckpoint(filepath.Join(l.dir, recoveryPointFile), l.recoveryPoint); err != nil {
		return err
	}
	return writeOffsetCheckpoint(filepath.Join(l.dir, highWatermarkFile), l.hw)
}

// Close flushes and closes the log.
func (l *Log) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return nil
	}
	err := l.flushLocked()
	l.closed = true
	return errors.Join(err, l.closeSegments())
}

// Abandon closes file handles without flushing or checkpointing (simulates a crash in tests).
func (l *Log) Abandon() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.closed = true
	_ = l.closeSegments()
}

func (l *Log) closeSegments() error {
	var errs []error
	for _, s := range l.segments {
		errs = append(errs, s.close())
	}
	return errors.Join(errs...)
}

// Delete closes the log and removes its directory.
func (l *Log) Delete() error {
	l.Abandon()
	return os.RemoveAll(l.dir)
}
