package storage

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"sort"
	"time"
)

const (
	logExt   = ".log"
	indexExt = ".index"
	// indexEntrySize is relOffset uint32 + filePos uint32.
	indexEntrySize = 8
	// maxSegmentFileSize keeps file positions within uint32.
	maxSegmentFileSize = math.MaxUint32
)

type indexEntry struct {
	rel uint32 // offset - segment base
	pos uint32 // byte position of the batch in the .log file
}

// Segment is one log file plus its sparse offset index. Files are named after
// the segment's base offset: 00000000000000001234.log / .index.
//
// The .log file is written with WriteAt at the current end and read with
// ReadAt; no mmap is used, which keeps deletes simple on Windows.
type Segment struct {
	dir           string
	base          int64
	logF          *os.File
	idxF          *os.File
	size          int64 // bytes of valid data in the .log file
	next          int64 // offset after the last batch
	entries       []indexEntry
	bytesSinceIdx int
	maxTS         int64
	created       time.Time
	indexInterval int
	sealed        bool
}

func (s *Segment) logPath() string   { return filepath.Join(s.dir, segmentFileName(s.base, logExt)) }
func (s *Segment) indexPath() string { return filepath.Join(s.dir, segmentFileName(s.base, indexExt)) }

// createSegment creates new, empty segment files at base.
func createSegment(dir string, base int64, indexInterval int, now time.Time) (*Segment, error) {
	s := &Segment{dir: dir, base: base, next: base, indexInterval: indexInterval, created: now, maxTS: -1}
	var err error
	if s.logF, err = os.OpenFile(s.logPath(), os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o644); err != nil {
		return nil, err
	}
	if s.idxF, err = os.OpenFile(s.indexPath(), os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o644); err != nil {
		s.logF.Close()
		return nil, err
	}
	syncDir(dir)
	return s, nil
}

// openSegment opens existing segment files. When recover is true (or the
// index is unusable) the whole .log file is scanned, CRCs are verified, the
// file is truncated at the first invalid or partial batch and the index is
// rebuilt. It returns the number of bytes truncated.
func openSegment(dir string, base int64, indexInterval int, recover bool) (*Segment, int64, error) {
	s := &Segment{dir: dir, base: base, next: base, indexInterval: indexInterval, maxTS: -1}
	var err error
	if s.logF, err = os.OpenFile(s.logPath(), os.O_RDWR, 0o644); err != nil {
		return nil, 0, err
	}
	if s.idxF, err = os.OpenFile(s.indexPath(), os.O_CREATE|os.O_RDWR, 0o644); err != nil {
		s.logF.Close()
		return nil, 0, err
	}
	st, err := s.logF.Stat()
	if err != nil {
		s.close()
		return nil, 0, err
	}
	fileSize := st.Size()
	s.created = st.ModTime()

	if !recover {
		if ok := s.loadTrusted(fileSize); ok {
			return s, 0, nil
		}
	}
	truncated, err := s.recover(fileSize)
	if err != nil {
		s.close()
		return nil, 0, err
	}
	return s, truncated, nil
}

// loadTrusted loads the index and scans batch headers from the last indexed
// position to the end. It reports false if anything looks inconsistent.
func (s *Segment) loadTrusted(fileSize int64) bool {
	raw, err := io.ReadAll(io.NewSectionReader(s.idxF, 0, 1<<40))
	if err != nil || len(raw)%indexEntrySize != 0 {
		return false
	}
	entries := make([]indexEntry, 0, len(raw)/indexEntrySize)
	for i := 0; i < len(raw); i += indexEntrySize {
		e := indexEntry{rel: binary.BigEndian.Uint32(raw[i:]), pos: binary.BigEndian.Uint32(raw[i+4:])}
		if n := len(entries); n > 0 && (e.rel <= entries[n-1].rel || e.pos <= entries[n-1].pos) {
			return false
		}
		if int64(e.pos) >= fileSize {
			return false
		}
		entries = append(entries, e)
	}
	start := int64(0)
	if n := len(entries); n > 0 {
		start = int64(entries[n-1].pos)
	}
	res, err := s.scan(start, fileSize, false, -1)
	if err != nil || res.validEnd != fileSize {
		return false
	}
	if n := len(entries); n > 0 && res.firstBase != s.base+int64(entries[n-1].rel) {
		return false
	}
	s.entries = entries
	s.size = fileSize
	if res.count > 0 {
		s.next = res.next
	} else if fileSize > 0 {
		return false
	}
	s.maxTS = res.maxTS
	s.bytesSinceIdx = int(fileSize - start)
	return true
}

type scanResult struct {
	validEnd  int64 // position after the last good batch
	next      int64 // offset after the last good batch
	firstBase int64
	maxTS     int64
	count     int
	entries   []indexEntry // only when building the index
}

// scan walks batches in [start, fileSize). With verify it reads and checks every
// full batch (CRC, framing, offset continuity). expectBase is the base offset
// the first batch must have (-1 = do not check). Scanning stops at the first
// bad or partial batch; validEnd reports where.
func (s *Segment) scan(start, fileSize int64, verify bool, expectBase int64) (scanResult, error) {
	res := scanResult{validEnd: start, next: expectBase, firstBase: -1, maxTS: -1}
	hdr := make([]byte, BatchHeaderSize)
	var buf []byte
	pos := start
	sinceIdx := 0 // bytes since the last index entry (same rule as append)
	for pos < fileSize {
		if fileSize-pos < BatchHeaderSize {
			break
		}
		if _, err := s.logF.ReadAt(hdr, pos); err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return res, err
		}
		size, err := BatchSizeAt(hdr)
		if err != nil || pos+int64(size) > fileSize {
			break
		}
		b := Batch(hdr)
		if verify {
			if cap(buf) < size {
				buf = make([]byte, size)
			}
			buf = buf[:size]
			if _, err := s.logF.ReadAt(buf, pos); err != nil {
				break
			}
			b = Batch(buf)
			if b.Validate() != nil {
				break
			}
		} else if c := b.RecordCount(); c <= 0 || b.LastOffsetDelta() != c-1 {
			break
		}
		base := b.BaseOffset()
		if base < s.base || (res.next >= 0 && base != res.next) {
			break
		}
		if b.LastOffset()-s.base > math.MaxUint32 {
			break
		}
		if verify && pos > 0 && sinceIdx >= s.indexInterval {
			res.entries = append(res.entries, indexEntry{rel: uint32(base - s.base), pos: uint32(pos)})
			sinceIdx = 0
		}
		if res.firstBase < 0 {
			res.firstBase = base
		}
		if ts := b.MaxTimestamp(); ts > res.maxTS {
			res.maxTS = ts
		}
		res.next = b.NextOffset()
		res.count++
		pos += int64(size)
		sinceIdx += size
		res.validEnd = pos
	}
	if res.count == 0 {
		res.next = s.base
	}
	return res, nil
}

func (s *Segment) recover(fileSize int64) (int64, error) {
	res, err := s.scan(0, fileSize, true, s.base)
	if err != nil {
		return 0, err
	}
	truncated := fileSize - res.validEnd
	if truncated > 0 {
		if err := s.logF.Truncate(res.validEnd); err != nil {
			return 0, err
		}
		if err := s.logF.Sync(); err != nil {
			return 0, err
		}
	}
	s.size = res.validEnd
	s.next = res.next
	s.maxTS = res.maxTS
	s.entries = res.entries
	s.bytesSinceIdx = 0
	if n := len(s.entries); n > 0 {
		s.bytesSinceIdx = int(s.size - int64(s.entries[n-1].pos))
	} else {
		s.bytesSinceIdx = int(s.size)
	}
	if err := s.rewriteIndex(); err != nil {
		return 0, err
	}
	return truncated, nil
}

func (s *Segment) rewriteIndex() error {
	buf := s.indexBytes()
	if err := s.idxF.Truncate(0); err != nil {
		return err
	}
	if len(buf) > 0 {
		if _, err := s.idxF.WriteAt(buf, 0); err != nil {
			return err
		}
	}
	return s.idxF.Sync()
}

func (s *Segment) indexBytes() []byte {
	buf := make([]byte, len(s.entries)*indexEntrySize)
	for i, e := range s.entries {
		binary.BigEndian.PutUint32(buf[i*indexEntrySize:], e.rel)
		binary.BigEndian.PutUint32(buf[i*indexEntrySize+4:], e.pos)
	}
	return buf
}

// canFit reports whether b can be appended without overflowing positions or
// relative offsets.
func (s *Segment) canFit(b Batch) bool {
	return s.size+int64(len(b)) <= maxSegmentFileSize && b.LastOffset()-s.base <= math.MaxUint32
}

// append writes one batch whose base offset must equal s.next.
func (s *Segment) append(b Batch) error {
	if s.sealed {
		return errors.New("storage: append to sealed segment")
	}
	if b.BaseOffset() != s.next {
		return fmt.Errorf("storage: batch base %d != segment next %d", b.BaseOffset(), s.next)
	}
	if s.size > 0 && s.bytesSinceIdx >= s.indexInterval {
		e := indexEntry{rel: uint32(b.BaseOffset() - s.base), pos: uint32(s.size)}
		var raw [indexEntrySize]byte
		binary.BigEndian.PutUint32(raw[:], e.rel)
		binary.BigEndian.PutUint32(raw[4:], e.pos)
		if _, err := s.idxF.WriteAt(raw[:], int64(len(s.entries))*indexEntrySize); err != nil {
			return err
		}
		s.entries = append(s.entries, e)
		s.bytesSinceIdx = 0
	}
	if _, err := s.logF.WriteAt(b, s.size); err != nil {
		return err
	}
	s.size += int64(len(b))
	s.bytesSinceIdx += len(b)
	s.next = b.NextOffset()
	if ts := b.MaxTimestamp(); ts > s.maxTS {
		s.maxTS = ts
	}
	return nil
}

// lookup returns the file position of the last indexed batch at or before offset.
func (s *Segment) lookup(offset int64) int64 {
	rel := offset - s.base
	i := sort.Search(len(s.entries), func(i int) bool { return int64(s.entries[i].rel) > rel })
	if i == 0 {
		return 0
	}
	return int64(s.entries[i-1].pos)
}

// batchHeaderAt reads the fixed header of the batch at pos.
func (s *Segment) batchHeaderAt(pos int64, hdr []byte) (Batch, int, error) {
	if _, err := s.logF.ReadAt(hdr[:BatchHeaderSize], pos); err != nil {
		return nil, 0, err
	}
	size, err := BatchSizeAt(hdr)
	if err != nil {
		return nil, 0, err
	}
	return Batch(hdr[:BatchHeaderSize]), size, nil
}

// findPosition returns the position of the first batch whose last offset is
// >= offset, or s.size if there is none.
func (s *Segment) findPosition(offset int64) (int64, error) {
	hdr := make([]byte, BatchHeaderSize)
	pos := s.lookup(offset)
	for pos < s.size {
		b, size, err := s.batchHeaderAt(pos, hdr)
		if err != nil {
			return 0, err
		}
		if b.LastOffset() >= offset {
			return pos, nil
		}
		pos += int64(size)
	}
	return s.size, nil
}

// read returns whole batches starting with the one containing offset, stopping
// before any batch whose last offset is >= maxOffset, and after maxBytes (but
// always at least one batch if one qualifies and minOne is set). It also
// returns the offset after the last returned batch (offset if none).
func (s *Segment) read(offset int64, maxBytes int, maxOffset int64, minOne bool) ([]byte, int64, error) {
	start, err := s.findPosition(offset)
	if err != nil {
		return nil, offset, err
	}
	hdr := make([]byte, BatchHeaderSize)
	end := start
	next := offset
	for end < s.size {
		b, size, err := s.batchHeaderAt(end, hdr)
		if err != nil {
			return nil, offset, err
		}
		if b.LastOffset() >= maxOffset {
			break
		}
		if int(end-start)+size > maxBytes && !(minOne && end == start) {
			break
		}
		end += int64(size)
		next = b.NextOffset()
	}
	if end == start {
		return nil, offset, nil
	}
	out := make([]byte, end-start)
	if _, err := s.logF.ReadAt(out, start); err != nil {
		return nil, offset, err
	}
	return out, next, nil
}

// truncateTo removes every batch whose last offset is >= offset. A batch that
// straddles offset is removed entirely. It returns the bytes removed.
func (s *Segment) truncateTo(offset int64) (int64, error) {
	if offset >= s.next {
		return 0, nil
	}
	hdr := make([]byte, BatchHeaderSize)
	pos := s.lookup(offset)
	newNext := s.base
	if pos > 0 {
		// Offset of the batch at pos is known from the index.
		for _, e := range s.entries {
			if int64(e.pos) == pos {
				newNext = s.base + int64(e.rel)
			}
		}
	}
	for pos < s.size {
		b, size, err := s.batchHeaderAt(pos, hdr)
		if err != nil {
			return 0, err
		}
		if b.LastOffset() >= offset {
			break
		}
		newNext = b.NextOffset()
		pos += int64(size)
	}
	removed := s.size - pos
	if err := s.logF.Truncate(pos); err != nil {
		return 0, err
	}
	keep := sort.Search(len(s.entries), func(i int) bool { return int64(s.entries[i].pos) >= pos })
	s.entries = s.entries[:keep]
	if err := s.idxF.Truncate(int64(keep) * indexEntrySize); err != nil {
		return 0, err
	}
	s.size = pos
	s.next = newNext
	s.sealed = false
	if n := len(s.entries); n > 0 {
		s.bytesSinceIdx = int(s.size - int64(s.entries[n-1].pos))
	} else {
		s.bytesSinceIdx = int(s.size)
	}
	// maxTimestamp is recomputed from the remaining tail.
	res, err := s.scan(s.lookup(s.next), s.size, false, -1)
	if err == nil {
		s.maxTS = res.maxTS
	}
	if err := s.flush(); err != nil {
		return 0, err
	}
	return removed, nil
}

func (s *Segment) flush() error {
	if err := s.logF.Sync(); err != nil {
		return err
	}
	return s.idxF.Sync()
}

func (s *Segment) seal() error {
	if err := s.flush(); err != nil {
		return err
	}
	s.sealed = true
	return nil
}

func (s *Segment) close() error {
	var errs []error
	if s.logF != nil {
		errs = append(errs, s.logF.Close())
	}
	if s.idxF != nil {
		errs = append(errs, s.idxF.Close())
	}
	return errors.Join(errs...)
}

// remove closes and deletes the segment files (log first, so a crash in
// between leaves an orphan index that Open cleans up).
func (s *Segment) remove() error {
	_ = s.close()
	if err := os.Remove(s.logPath()); err != nil && !os.IsNotExist(err) {
		return err
	}
	if err := os.Remove(s.indexPath()); err != nil && !os.IsNotExist(err) {
		return err
	}
	syncDir(s.dir)
	return nil
}

// ReadAt reads raw bytes of the .log file (used by tiered upload).
func (s *Segment) ReadAt(p []byte, off int64) (int, error) {
	if off >= s.size {
		return 0, io.EOF
	}
	if rem := s.size - off; int64(len(p)) > rem {
		n, err := s.logF.ReadAt(p[:rem], off)
		if err == nil {
			err = io.EOF
		}
		return n, err
	}
	return s.logF.ReadAt(p, off)
}
