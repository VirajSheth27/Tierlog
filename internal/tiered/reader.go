package tiered

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"sort"
	"strconv"

	pb "tierlog/gen/tierlog/v1"
	"tierlog/internal/failpoint"
	"tierlog/internal/objstore"
	"tierlog/internal/storage"
)

// Upload writes a segment's index and log objects under key. The index goes
// first: the .log object appearing last means a listing never shows a
// complete-looking segment without its index. Either way, nothing is
// visible to readers until the controller commits the segment.
func Upload(ctx context.Context, store objstore.Store, fp *failpoint.Registry, key string, logBytes, indexBytes []byte) error {
	if err := store.Put(ctx, key+IndexSuffix, indexBytes); err != nil {
		return fmt.Errorf("upload index: %w", err)
	}
	if err := fp.Inject(failpoint.TieredAfterUploadBeforeIndex); err != nil {
		return err
	}
	if err := store.Put(ctx, key+LogSuffix, logBytes); err != nil {
		return fmt.Errorf("upload log: %w", err)
	}
	return nil
}

// Reader serves fetches of tiered offsets from object storage, through the
// chunk cache.
type Reader struct {
	Store     objstore.Store
	Cache     *Cache
	ChunkSize int64
	OnHit     func()
	OnMiss    func()
}

func (r *Reader) cached(ctx context.Context, cacheKey, objKey string, off, n int64) ([]byte, error) {
	if r.Cache != nil {
		if data, ok := r.Cache.Get(cacheKey); ok {
			if r.OnHit != nil {
				r.OnHit()
			}
			return data, nil
		}
	}
	if r.OnMiss != nil {
		r.OnMiss()
	}
	data, err := r.Store.GetRange(ctx, objKey, off, n)
	if err != nil {
		return nil, err
	}
	if r.Cache != nil {
		r.Cache.Put(cacheKey, data)
	}
	return data, nil
}

// segReader reads byte ranges of one remote .log object via cached chunks.
type segReader struct {
	r    *Reader
	ctx  context.Context
	seg  *pb.RemoteSegment
	size int64
}

func (s *segReader) readAt(off, n int64) ([]byte, error) {
	if off < 0 || off+n > s.size {
		return nil, fmt.Errorf("remote read [%d,%d) beyond segment size %d", off, off+n, s.size)
	}
	chunk := s.r.ChunkSize
	out := make([]byte, 0, n)
	for n > 0 {
		idx := off / chunk
		data, err := s.r.cached(s.ctx, s.seg.ObjectKey+LogSuffix+"#"+strconv.FormatInt(idx, 10),
			s.seg.ObjectKey+LogSuffix, idx*chunk, chunk)
		if err != nil {
			return nil, err
		}
		in := off - idx*chunk
		if in >= int64(len(data)) {
			return nil, errors.New("remote chunk shorter than expected")
		}
		take := int64(len(data)) - in
		if take > n {
			take = n
		}
		out = append(out, data[in:in+take]...)
		off += take
		n -= take
	}
	return out, nil
}

// Read returns whole batches from seg starting with the one containing
// offset, never including a batch whose last offset is >= maxOffset, up to
// maxBytes (at least one batch). Every batch's CRC is verified.
func (r *Reader) Read(ctx context.Context, seg *pb.RemoteSegment, offset int64, maxBytes int, maxOffset int64) ([]byte, error) {
	if r.ChunkSize <= 0 {
		r.ChunkSize = 1 << 20
	}
	idx, err := r.cached(ctx, seg.ObjectKey+IndexSuffix, seg.ObjectKey+IndexSuffix, 0, -1)
	if err != nil {
		return nil, fmt.Errorf("remote index: %w", err)
	}
	if len(idx)%8 != 0 {
		return nil, fmt.Errorf("remote index %s is corrupt", seg.ObjectKey)
	}
	// Floor lookup in the sparse index (relOffset uint32, position uint32).
	n := len(idx) / 8
	rel := offset - seg.BaseOffset
	i := sort.Search(n, func(i int) bool { return int64(binary.BigEndian.Uint32(idx[i*8:])) > rel })
	pos := int64(0)
	if i > 0 {
		pos = int64(binary.BigEndian.Uint32(idx[(i-1)*8+4:]))
	}
	sr := &segReader{r: r, ctx: ctx, seg: seg, size: seg.SizeBytes}

	start, end := int64(-1), int64(-1)
	for pos < sr.size {
		hdr, err := sr.readAt(pos, storage.BatchHeaderSize)
		if err != nil {
			return nil, err
		}
		size, err := storage.BatchSizeAt(hdr)
		if err != nil {
			return nil, err
		}
		b := storage.Batch(hdr)
		if b.LastOffset() < offset {
			pos += int64(size)
			continue
		}
		if b.LastOffset() >= maxOffset {
			break
		}
		if start < 0 {
			start = pos
		} else if int(pos+int64(size)-start) > maxBytes {
			break
		}
		pos += int64(size)
		end = pos
	}
	if start < 0 {
		return nil, nil
	}
	data, err := sr.readAt(start, end-start)
	if err != nil {
		return nil, err
	}
	batches, err := storage.SplitBatches(data)
	if err != nil {
		return nil, err
	}
	for _, b := range batches {
		if err := b.Validate(); err != nil {
			return nil, fmt.Errorf("remote segment %s: %w", seg.ObjectKey, err)
		}
	}
	return data, nil
}

// FindSegment returns the committed segment containing offset, if any.
func FindSegment(segs []*pb.RemoteSegment, offset int64) *pb.RemoteSegment {
	for _, s := range segs {
		if s.State == pb.RemoteSegmentState_COMMITTED && s.BaseOffset <= offset && offset <= s.EndOffset {
			return s
		}
	}
	return nil
}
