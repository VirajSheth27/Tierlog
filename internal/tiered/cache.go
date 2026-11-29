package tiered

import (
	"container/list"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"sync"
)

// Cache is a size-capped LRU cache of remote chunks stored as files on local
// disk, so repeated reads of tiered data do not go back to object storage.
// It is wiped on start-up (its contents are always re-fetchable).
type Cache struct {
	dir string
	max int64

	mu    sync.Mutex
	ll    *list.List // front = most recently used
	items map[string]*list.Element
	size  int64
}

type cacheEntry struct {
	key  string
	path string
	size int64
}

// NewCache creates (and empties) a cache directory capped at maxBytes.
func NewCache(dir string, maxBytes int64) (*Cache, error) {
	if err := os.RemoveAll(dir); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	return &Cache{dir: dir, max: maxBytes, ll: list.New(), items: map[string]*list.Element{}}, nil
}

func (c *Cache) pathFor(key string) string {
	h := sha256.Sum256([]byte(key))
	return filepath.Join(c.dir, hex.EncodeToString(h[:16]))
}

// Get returns a cached value.
func (c *Cache) Get(key string) ([]byte, bool) {
	c.mu.Lock()
	el, ok := c.items[key]
	if ok {
		c.ll.MoveToFront(el)
	}
	c.mu.Unlock()
	if !ok {
		return nil, false
	}
	data, err := os.ReadFile(el.Value.(*cacheEntry).path)
	if err != nil {
		c.remove(key)
		return nil, false
	}
	return data, true
}

// Put stores a value, evicting least recently used entries over the cap.
func (c *Cache) Put(key string, data []byte) {
	if int64(len(data)) > c.max {
		return
	}
	path := c.pathFor(key)
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		return
	}
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if el, ok := c.items[key]; ok {
		c.size -= el.Value.(*cacheEntry).size
		c.ll.Remove(el)
	}
	c.items[key] = c.ll.PushFront(&cacheEntry{key: key, path: path, size: int64(len(data))})
	c.size += int64(len(data))
	for c.size > c.max && c.ll.Len() > 0 {
		el := c.ll.Back()
		e := el.Value.(*cacheEntry)
		c.ll.Remove(el)
		delete(c.items, e.key)
		c.size -= e.size
		_ = os.Remove(e.path)
	}
}

func (c *Cache) remove(key string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if el, ok := c.items[key]; ok {
		e := el.Value.(*cacheEntry)
		c.ll.Remove(el)
		delete(c.items, key)
		c.size -= e.size
		_ = os.Remove(e.path)
	}
}

// Size returns the bytes currently cached.
func (c *Cache) Size() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.size
}
