// Package storage implements a partition replica's on-disk log: record batches,
// segment files with a sparse offset index, a leader-epoch cache, checkpoints
// and crash recovery.
package storage

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
)

// Record batch layout (big endian). The batch is the unit that is written to
// disk, replicated to followers and uploaded to object storage unchanged.
//
//	off  size  field
//	 0    8    baseOffset       set by the leader
//	 8    4    batchLength      bytes after this field
//	12    4    leaderEpoch      set by the leader
//	16    4    crc              CRC32C (Castagnoli) of bytes [20:]
//	20    2    attributes       0 = no compression (only value supported)
//	22    4    lastOffsetDelta  recordCount-1
//	26    8    firstTimestamp   ms
//	34    8    maxTimestamp     ms
//	42    4    recordCount
//	46    ...  records
//
// Because baseOffset and leaderEpoch come before the CRC field, the leader can
// stamp them without recomputing the checksum.
//
// Each record:
//
//	length varint | timestampDelta varint | offsetDelta varint |
//	keyLen varint (-1 = null) | key | valueLen varint (-1 = null) | value |
//	headerCount varint | { keyLen varint | key | valueLen varint | value }*
//
// Varints are zig-zag signed (encoding/binary.AppendVarint).
const (
	offBaseOffset      = 0
	offBatchLength     = 8
	offLeaderEpoch     = 12
	offCRC             = 16
	offAttributes      = 20
	offLastOffsetDelta = 22
	offFirstTimestamp  = 26
	offMaxTimestamp    = 34
	offRecordCount     = 42

	// BatchHeaderSize is the size of the fixed batch header.
	BatchHeaderSize = 46
	// LogOverhead is baseOffset + batchLength: what must be read to learn a batch's size.
	LogOverhead = 12
	// MaxBatchSize bounds a single batch.
	MaxBatchSize = 8 << 20
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// Errors returned by batch validation.
var (
	ErrCorrupt      = errors.New("storage: corrupt record batch")
	ErrInvalidBatch = errors.New("storage: invalid record batch")
)

// Header is a record header.
type Header struct {
	Key   string
	Value []byte
}

// Record is a decoded record.
type Record struct {
	Offset    int64
	Timestamp int64 // unix ms
	Key       []byte
	Value     []byte
	Headers   []Header
}

// Batch is a view over one encoded record batch.
type Batch []byte

// EncodeBatch encodes records into a new batch with baseOffset 0 and leader
// epoch -1. Record offsets are ignored (offsets are relative to the batch);
// a zero Timestamp is kept as zero.
func EncodeBatch(records []Record) (Batch, error) {
	if len(records) == 0 {
		return nil, fmt.Errorf("%w: no records", ErrInvalidBatch)
	}
	first, maxTS := records[0].Timestamp, records[0].Timestamp
	for _, r := range records {
		if r.Timestamp > maxTS {
			maxTS = r.Timestamp
		}
	}
	buf := make([]byte, BatchHeaderSize, BatchHeaderSize+64*len(records))
	var rec []byte
	for i, r := range records {
		rec = rec[:0]
		rec = binary.AppendVarint(rec, r.Timestamp-first)
		rec = binary.AppendVarint(rec, int64(i))
		rec = appendBytes(rec, r.Key)
		rec = appendBytes(rec, r.Value)
		rec = binary.AppendVarint(rec, int64(len(r.Headers)))
		for _, h := range r.Headers {
			rec = appendBytes(rec, []byte(h.Key))
			rec = appendBytes(rec, h.Value)
		}
		buf = binary.AppendVarint(buf, int64(len(rec)))
		buf = append(buf, rec...)
	}
	if len(buf) > MaxBatchSize {
		return nil, fmt.Errorf("%w: batch of %d bytes exceeds %d", ErrInvalidBatch, len(buf), MaxBatchSize)
	}
	be := binary.BigEndian
	be.PutUint64(buf[offBaseOffset:], 0)
	be.PutUint32(buf[offBatchLength:], uint32(len(buf)-LogOverhead))
	be.PutUint32(buf[offLeaderEpoch:], uint32(0xFFFFFFFF)) // -1
	be.PutUint16(buf[offAttributes:], 0)
	be.PutUint32(buf[offLastOffsetDelta:], uint32(len(records)-1))
	be.PutUint64(buf[offFirstTimestamp:], uint64(first))
	be.PutUint64(buf[offMaxTimestamp:], uint64(maxTS))
	be.PutUint32(buf[offRecordCount:], uint32(len(records)))
	be.PutUint32(buf[offCRC:], crc32.Checksum(buf[offAttributes:], castagnoli))
	return Batch(buf), nil
}

func appendBytes(b, v []byte) []byte {
	if v == nil {
		return binary.AppendVarint(b, -1)
	}
	b = binary.AppendVarint(b, int64(len(v)))
	return append(b, v...)
}

func (b Batch) BaseOffset() int64  { return int64(binary.BigEndian.Uint64(b[offBaseOffset:])) }
func (b Batch) LeaderEpoch() int32 { return int32(binary.BigEndian.Uint32(b[offLeaderEpoch:])) }
func (b Batch) CRC() uint32        { return binary.BigEndian.Uint32(b[offCRC:]) }
func (b Batch) LastOffsetDelta() int32 {
	return int32(binary.BigEndian.Uint32(b[offLastOffsetDelta:]))
}
func (b Batch) LastOffset() int64     { return b.BaseOffset() + int64(b.LastOffsetDelta()) }
func (b Batch) NextOffset() int64     { return b.LastOffset() + 1 }
func (b Batch) FirstTimestamp() int64 { return int64(binary.BigEndian.Uint64(b[offFirstTimestamp:])) }
func (b Batch) MaxTimestamp() int64   { return int64(binary.BigEndian.Uint64(b[offMaxTimestamp:])) }
func (b Batch) RecordCount() int32    { return int32(binary.BigEndian.Uint32(b[offRecordCount:])) }
func (b Batch) Size() int             { return len(b) }

// SetBaseOffset stamps the base offset. It does not affect the CRC.
func (b Batch) SetBaseOffset(o int64) { binary.BigEndian.PutUint64(b[offBaseOffset:], uint64(o)) }

// SetLeaderEpoch stamps the leader epoch. It does not affect the CRC.
func (b Batch) SetLeaderEpoch(e int32) { binary.BigEndian.PutUint32(b[offLeaderEpoch:], uint32(e)) }

// ComputeCRC returns the CRC32C of the checksummed region.
func (b Batch) ComputeCRC() uint32 { return crc32.Checksum(b[offAttributes:], castagnoli) }

// Validate checks framing, header sanity and the CRC.
func (b Batch) Validate() error {
	if len(b) < BatchHeaderSize {
		return fmt.Errorf("%w: %d bytes is shorter than the header", ErrCorrupt, len(b))
	}
	if n := int(binary.BigEndian.Uint32(b[offBatchLength:])); n+LogOverhead != len(b) {
		return fmt.Errorf("%w: batchLength %d does not match %d bytes", ErrCorrupt, n, len(b)-LogOverhead)
	}
	if got, want := b.ComputeCRC(), b.CRC(); got != want {
		return fmt.Errorf("%w: crc mismatch (computed %08x, stored %08x)", ErrCorrupt, got, want)
	}
	if attr := binary.BigEndian.Uint16(b[offAttributes:]); attr != 0 {
		return fmt.Errorf("%w: unsupported attributes %d", ErrInvalidBatch, attr)
	}
	if c := b.RecordCount(); c <= 0 || b.LastOffsetDelta() != c-1 {
		return fmt.Errorf("%w: recordCount %d, lastOffsetDelta %d", ErrInvalidBatch, c, b.LastOffsetDelta())
	}
	return nil
}

// Records decodes all records in the batch.
func (b Batch) Records() ([]Record, error) {
	if err := b.Validate(); err != nil {
		return nil, err
	}
	base, first := b.BaseOffset(), b.FirstTimestamp()
	n := int(b.RecordCount())
	out := make([]Record, 0, n)
	p := b[BatchHeaderSize:]
	for i := 0; i < n; i++ {
		length, k := binary.Varint(p)
		if k <= 0 || length < 0 || int(length) > len(p)-k {
			return nil, fmt.Errorf("%w: bad record length", ErrCorrupt)
		}
		rd := reader{buf: p[k : k+int(length)]}
		p = p[k+int(length):]
		tsDelta := rd.varint()
		offDelta := rd.varint()
		key := rd.bytes()
		val := rd.bytes()
		hc := rd.varint()
		var hdrs []Header
		if hc < 0 || hc > int64(len(rd.buf)) {
			rd.err = true
		} else if hc > 0 {
			hdrs = make([]Header, 0, hc)
			for j := int64(0); j < hc && !rd.err; j++ {
				hk := rd.bytes()
				hv := rd.bytes()
				hdrs = append(hdrs, Header{Key: string(hk), Value: hv})
			}
		}
		if rd.err {
			return nil, fmt.Errorf("%w: bad record %d", ErrCorrupt, i)
		}
		out = append(out, Record{Offset: base + offDelta, Timestamp: first + tsDelta, Key: key, Value: val, Headers: hdrs})
	}
	return out, nil
}

type reader struct {
	buf []byte
	err bool
}

func (r *reader) varint() int64 {
	if r.err {
		return 0
	}
	v, n := binary.Varint(r.buf)
	if n <= 0 {
		r.err = true
		return 0
	}
	r.buf = r.buf[n:]
	return v
}

func (r *reader) bytes() []byte {
	n := r.varint()
	if r.err || n < 0 {
		return nil
	}
	if n > int64(len(r.buf)) {
		r.err = true
		return nil
	}
	v := r.buf[:n:n]
	r.buf = r.buf[n:]
	return v
}

// BatchSizeAt returns the total size of the batch starting at buf[0], or an
// error if buf is too short to tell or the length field is implausible.
func BatchSizeAt(buf []byte) (int, error) {
	if len(buf) < LogOverhead {
		return 0, fmt.Errorf("%w: truncated batch header", ErrCorrupt)
	}
	n := int(binary.BigEndian.Uint32(buf[offBatchLength:]))
	if n < BatchHeaderSize-LogOverhead || n > MaxBatchSize {
		return 0, fmt.Errorf("%w: implausible batch length %d", ErrCorrupt, n)
	}
	return n + LogOverhead, nil
}

// SplitBatches splits buf into complete batches. It fails if buf contains a
// partial or malformed batch. It does not verify CRCs.
func SplitBatches(buf []byte) ([]Batch, error) {
	var out []Batch
	for len(buf) > 0 {
		size, err := BatchSizeAt(buf)
		if err != nil {
			return nil, err
		}
		if size > len(buf) {
			return nil, fmt.Errorf("%w: partial batch (%d of %d bytes)", ErrCorrupt, len(buf), size)
		}
		out = append(out, Batch(buf[:size:size]))
		buf = buf[size:]
	}
	return out, nil
}
