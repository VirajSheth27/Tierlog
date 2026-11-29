// Package objstore abstracts the S3-compatible object storage used for
// tiered segments, with a MinIO/S3 implementation and an in-memory one for
// tests.
package objstore

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"
)

// ErrNotFound is returned when an object does not exist.
var ErrNotFound = errors.New("objstore: object not found")

// ObjectInfo describes a stored object.
type ObjectInfo struct {
	Key          string
	Size         int64
	LastModified time.Time
}

// Store is the subset of S3 that TierLog needs. Puts are whole-object and
// atomic: an object is either fully visible or absent.
type Store interface {
	Put(ctx context.Context, key string, data []byte) error
	// GetRange reads length bytes at off (length < 0 = to the end).
	GetRange(ctx context.Context, key string, off, length int64) ([]byte, error)
	Delete(ctx context.Context, key string) error
	List(ctx context.Context, prefix string) ([]ObjectInfo, error)
}

// Memory is an in-memory Store. Fail hooks let tests inject errors.
type Memory struct {
	mu      sync.Mutex
	objects map[string]memObject
	// FailPut, if set, is consulted before every Put; a non-nil error aborts it.
	FailPut func(key string) error
	puts    int
	gets    int
}

type memObject struct {
	data []byte
	mod  time.Time
}

// NewMemory returns an empty in-memory store.
func NewMemory() *Memory { return &Memory{objects: map[string]memObject{}} }

func (m *Memory) Put(_ context.Context, key string, data []byte) error {
	m.mu.Lock()
	hook := m.FailPut
	m.mu.Unlock()
	if hook != nil {
		if err := hook(key); err != nil {
			return err
		}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.objects[key] = memObject{data: append([]byte(nil), data...), mod: time.Now()}
	m.puts++
	return nil
}

func (m *Memory) GetRange(_ context.Context, key string, off, length int64) ([]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	o, ok := m.objects[key]
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrNotFound, key)
	}
	m.gets++
	if off < 0 || off > int64(len(o.data)) {
		return nil, fmt.Errorf("objstore: offset %d out of range for %s (%d bytes)", off, key, len(o.data))
	}
	end := int64(len(o.data))
	if length >= 0 && off+length < end {
		end = off + length
	}
	return append([]byte(nil), o.data[off:end]...), nil
}

func (m *Memory) Delete(_ context.Context, key string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.objects, key)
	return nil
}

func (m *Memory) List(_ context.Context, prefix string) ([]ObjectInfo, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []ObjectInfo
	for k, o := range m.objects {
		if strings.HasPrefix(k, prefix) {
			out = append(out, ObjectInfo{Key: k, Size: int64(len(o.data)), LastModified: o.mod})
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Key < out[j].Key })
	return out, nil
}

// SetModTime backdates an object (tests of orphan cleanup).
func (m *Memory) SetModTime(key string, t time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if o, ok := m.objects[key]; ok {
		o.mod = t
		m.objects[key] = o
	}
}

// Stats returns the number of Puts and GetRanges served.
func (m *Memory) Stats() (puts, gets int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.puts, m.gets
}
