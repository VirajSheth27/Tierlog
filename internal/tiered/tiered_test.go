package tiered

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"

	pb "tierlog/gen/tierlog/v1"
	"tierlog/internal/objstore"
	"tierlog/internal/storage"
)

func TestCacheEvictsLRU(t *testing.T) {
	c, err := NewCache(filepath.Join(t.TempDir(), "cache"), 10)
	if err != nil {
		t.Fatal(err)
	}
	c.Put("a", []byte("1234"))
	c.Put("b", []byte("5678"))
	if _, ok := c.Get("a"); !ok { // a becomes most recent
		t.Fatal("a missing")
	}
	c.Put("c", []byte("9999")) // evicts b
	if _, ok := c.Get("b"); ok {
		t.Fatal("b should have been evicted")
	}
	if v, ok := c.Get("a"); !ok || string(v) != "1234" {
		t.Fatal("a evicted")
	}
	if c.Size() != 8 {
		t.Fatalf("size %d", c.Size())
	}
}

func TestKeys(t *testing.T) {
	k := SegmentKey("orders", 2, 100, 199, 3)
	if KeyPrefixOf(k+LogSuffix) != k || KeyPrefixOf(k+IndexSuffix) != k || KeyPrefixOf("other") != "" {
		t.Fatal("prefix")
	}
	if k == SegmentKey("orders", 2, 100, 199, 3) {
		t.Fatal("keys must be unique per attempt")
	}
}

// TestRemoteReadMatchesLocal uploads a sealed segment and checks that reading
// any offset remotely returns the same bytes as reading it locally.
func TestRemoteReadMatchesLocal(t *testing.T) {
	l, _, err := storage.Open(t.TempDir(), storage.Options{SegmentBytes: 8192, IndexIntervalBytes: 256})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	for i := 0; i < 120; i++ {
		recs := []storage.Record{{Timestamp: int64(i), Value: []byte(fmt.Sprintf("value-%03d-padding-padding", i))}}
		if i%3 == 0 {
			recs = append(recs, storage.Record{Value: []byte("extra")})
		}
		b, _ := storage.EncodeBatch(recs)
		if _, err := l.AppendAsLeader(b, 1); err != nil {
			t.Fatal(err)
		}
	}
	s := l.Segments()[0]
	logBytes, idx, err := l.SegmentData(s.BaseOffset)
	if err != nil {
		t.Fatal(err)
	}
	store := objstore.NewMemory()
	key := SegmentKey("t", 0, s.BaseOffset, s.LastOffset(), 1)
	if err := Upload(context.Background(), store, nil, key, logBytes, idx); err != nil {
		t.Fatal(err)
	}
	cache, _ := NewCache(filepath.Join(t.TempDir(), "c"), 1<<20)
	hits, misses := 0, 0
	r := &Reader{Store: store, Cache: cache, ChunkSize: 1000, OnHit: func() { hits++ }, OnMiss: func() { misses++ }}
	seg := &pb.RemoteSegment{BaseOffset: s.BaseOffset, EndOffset: s.LastOffset(), ObjectKey: key,
		SizeBytes: int64(len(logBytes)), State: pb.RemoteSegmentState_COMMITTED}
	for off := s.BaseOffset; off <= s.LastOffset(); off++ {
		for _, maxBytes := range []int{1, 500, 1 << 20} {
			want, _ := l.Read(off, maxBytes, s.NextOffset)
			// Local reads may continue into the next segment; clip to this one.
			wb, _ := storage.SplitBatches(want)
			var clipped []byte
			for _, b := range wb {
				if b.LastOffset() <= s.LastOffset() {
					clipped = append(clipped, b...)
				}
			}
			got, err := r.Read(context.Background(), seg, off, maxBytes, s.NextOffset)
			if err != nil {
				t.Fatalf("offset %d: %v", off, err)
			}
			if string(got) != string(clipped) {
				t.Fatalf("offset %d maxBytes %d: remote %d bytes, local %d bytes", off, maxBytes, len(got), len(clipped))
			}
		}
	}
	if hits == 0 || misses == 0 {
		t.Fatalf("cache not exercised: hits=%d misses=%d", hits, misses)
	}
	// maxOffset is respected.
	got, _ := r.Read(context.Background(), seg, s.BaseOffset, 1<<20, s.BaseOffset+5)
	bs, _ := storage.SplitBatches(got)
	for _, b := range bs {
		if b.LastOffset() >= s.BaseOffset+5 {
			t.Fatalf("batch ending at %d returned with maxOffset %d", b.LastOffset(), s.BaseOffset+5)
		}
	}
	if FindSegment([]*pb.RemoteSegment{seg}, s.LastOffset()+1) != nil || FindSegment([]*pb.RemoteSegment{seg}, s.BaseOffset) != seg {
		t.Fatal("FindSegment")
	}
}
