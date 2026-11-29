package objstore

import (
	"bytes"
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"tierlog/internal/config"
)

// testStore exercises any Store implementation.
func testStore(t *testing.T, s Store, prefix string) {
	ctx := context.Background()
	data := []byte("0123456789abcdef")
	if err := s.Put(ctx, prefix+"a/seg.log", data); err != nil {
		t.Fatal(err)
	}
	if err := s.Put(ctx, prefix+"a/seg.index", []byte("idx")); err != nil {
		t.Fatal(err)
	}
	if err := s.Put(ctx, prefix+"b/other.log", []byte("x")); err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		off, n int64
		want   string
	}{{0, -1, "0123456789abcdef"}, {4, 3, "456"}, {10, -1, "abcdef"}, {14, 10, "ef"}}
	for _, c := range cases {
		got, err := s.GetRange(ctx, prefix+"a/seg.log", c.off, c.n)
		if err != nil || !bytes.Equal(got, []byte(c.want)) {
			t.Fatalf("GetRange(%d,%d) = %q, %v; want %q", c.off, c.n, got, err, c.want)
		}
	}
	if _, err := s.GetRange(ctx, prefix+"missing", 0, -1); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing key: %v", err)
	}
	objs, err := s.List(ctx, prefix+"a/")
	if err != nil || len(objs) != 2 || objs[0].Size == 0 {
		t.Fatalf("list: %v %v", objs, err)
	}
	if err := s.Delete(ctx, prefix+"a/seg.log"); err != nil {
		t.Fatal(err)
	}
	if objs, _ := s.List(ctx, prefix+"a/"); len(objs) != 1 {
		t.Fatalf("after delete: %v", objs)
	}
	// Deleting a missing object is not an error (S3 semantics).
	if err := s.Delete(ctx, prefix+"a/seg.log"); err != nil {
		t.Fatal(err)
	}
}

func TestMemory(t *testing.T) {
	m := NewMemory()
	testStore(t, m, "")
	m.FailPut = func(string) error { return errors.New("boom") }
	if err := m.Put(context.Background(), "k", nil); err == nil {
		t.Fatal("FailPut ignored")
	}
}

// TestS3 runs against a real MinIO when TIERLOG_TEST_S3_ENDPOINT is set, e.g.
// TIERLOG_TEST_S3_ENDPOINT=localhost:9000 go test ./internal/objstore/
func TestS3(t *testing.T) {
	ep := os.Getenv("TIERLOG_TEST_S3_ENDPOINT")
	if ep == "" {
		t.Skip("set TIERLOG_TEST_S3_ENDPOINT to run against MinIO")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	s, err := NewS3(ctx, config.S3{Endpoint: ep, Bucket: "tierlog-test", AccessKey: "minioadmin", SecretKey: "minioadmin", Region: "us-east-1"})
	if err != nil {
		t.Fatal(err)
	}
	testStore(t, s, time.Now().Format("20060102150405.000")+"/")
}
