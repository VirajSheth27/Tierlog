package storage

import (
	"bytes"
	"errors"
	"testing"
)

func TestBatchRoundTrip(t *testing.T) {
	in := []Record{
		{Timestamp: 1000, Key: []byte("k1"), Value: []byte("v1")},
		{Timestamp: 1005, Key: nil, Value: []byte("v2"), Headers: []Header{{Key: "h", Value: []byte("x")}}},
		{Timestamp: 999, Key: []byte{}, Value: nil},
	}
	b, err := EncodeBatch(in)
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Validate(); err != nil {
		t.Fatal(err)
	}
	if b.RecordCount() != 3 || b.LastOffsetDelta() != 2 || b.MaxTimestamp() != 1005 || b.LeaderEpoch() != -1 {
		t.Fatalf("header: count=%d delta=%d maxTS=%d epoch=%d", b.RecordCount(), b.LastOffsetDelta(), b.MaxTimestamp(), b.LeaderEpoch())
	}
	// Leader stamping must not invalidate the CRC.
	b.SetBaseOffset(500)
	b.SetLeaderEpoch(7)
	if err := b.Validate(); err != nil {
		t.Fatalf("stamping broke CRC: %v", err)
	}
	out, err := b.Records()
	if err != nil {
		t.Fatal(err)
	}
	for i, r := range out {
		if r.Offset != 500+int64(i) || r.Timestamp != in[i].Timestamp ||
			!bytes.Equal(r.Key, in[i].Key) || !bytes.Equal(r.Value, in[i].Value) {
			t.Fatalf("record %d mismatch: %+v vs %+v", i, r, in[i])
		}
		if (r.Key == nil) != (in[i].Key == nil) || (r.Value == nil) != (in[i].Value == nil) {
			t.Fatalf("record %d nil-ness differs", i)
		}
	}
	if len(out[1].Headers) != 1 || out[1].Headers[0].Key != "h" || string(out[1].Headers[0].Value) != "x" {
		t.Fatalf("headers: %+v", out[1].Headers)
	}
	if b.LastOffset() != 502 || b.NextOffset() != 503 {
		t.Fatal("last/next offset")
	}
}

func TestBatchCorruptionDetected(t *testing.T) {
	b, _ := EncodeBatch([]Record{{Value: []byte("hello world")}})
	for i := offAttributes; i < len(b); i++ {
		c := append(Batch(nil), b...)
		c[i] ^= 0x40
		if err := c.Validate(); err == nil {
			t.Fatalf("flip at %d not detected", i)
		}
	}
	if err := b[:len(b)-1].Validate(); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("short batch: %v", err)
	}
}

func TestEncodeEmptyBatch(t *testing.T) {
	if _, err := EncodeBatch(nil); err == nil {
		t.Fatal("empty batch should fail")
	}
}

func TestSplitBatches(t *testing.T) {
	a, _ := EncodeBatch([]Record{{Value: []byte("a")}})
	b, _ := EncodeBatch([]Record{{Value: []byte("bb")}, {Value: []byte("cc")}})
	buf := append(append([]byte{}, a...), b...)
	got, err := SplitBatches(buf)
	if err != nil || len(got) != 2 || got[1].RecordCount() != 2 {
		t.Fatalf("got %d batches, err %v", len(got), err)
	}
	if _, err := SplitBatches(buf[:len(buf)-3]); err == nil {
		t.Fatal("partial batch should fail")
	}
}

func FuzzBatchRecords(f *testing.F) {
	b, _ := EncodeBatch([]Record{{Key: []byte("k"), Value: []byte("v"), Headers: []Header{{Key: "a", Value: []byte("b")}}}})
	f.Add([]byte(b))
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, data []byte) {
		// Must never panic, whatever the input.
		bb := Batch(data)
		_ = bb.Validate()
		_, _ = bb.Records()
		_, _ = SplitBatches(data)
	})
}
