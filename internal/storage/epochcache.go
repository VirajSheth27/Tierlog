package storage

import (
	"bufio"
	"bytes"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
)

// EpochEntry records the first offset written under a leader epoch.
type EpochEntry struct {
	Epoch       int32
	StartOffset int64
}

// EpochCache is the leader-epoch checkpoint: an ordered list of
// (epoch, startOffset). It answers "where does epoch E end?", which followers
// use to find the exact point where their log diverges from the leader's.
//
// File format (text):
//
//	0            version
//	N            number of entries
//	epoch offset (N lines)
type EpochCache struct {
	mu      sync.Mutex
	path    string
	entries []EpochEntry
}

const epochCacheVersion = 0

// OpenEpochCache loads the cache from path (an empty cache if missing).
func OpenEpochCache(path string) (*EpochCache, error) {
	c := &EpochCache{path: path}
	b, err := os.ReadFile(path)
	if os.IsNotExist(err) {
		return c, nil
	}
	if err != nil {
		return nil, err
	}
	sc := bufio.NewScanner(bytes.NewReader(b))
	line := 0
	var n int
	for sc.Scan() {
		txt := strings.TrimSpace(sc.Text())
		switch line {
		case 0:
			if v, err := strconv.Atoi(txt); err != nil || v != epochCacheVersion {
				return nil, fmt.Errorf("epoch cache %s: bad version %q", path, txt)
			}
		case 1:
			v, err := strconv.Atoi(txt)
			if err != nil || v < 0 {
				return nil, fmt.Errorf("epoch cache %s: bad count %q", path, txt)
			}
			n = v
		default:
			f := strings.Fields(txt)
			if len(f) != 2 {
				return nil, fmt.Errorf("epoch cache %s: bad line %q", path, txt)
			}
			e, err1 := strconv.ParseInt(f[0], 10, 32)
			o, err2 := strconv.ParseInt(f[1], 10, 64)
			if err1 != nil || err2 != nil {
				return nil, fmt.Errorf("epoch cache %s: bad line %q", path, txt)
			}
			c.entries = append(c.entries, EpochEntry{Epoch: int32(e), StartOffset: o})
		}
		line++
	}
	if len(c.entries) != n {
		return nil, fmt.Errorf("epoch cache %s: expected %d entries, found %d", path, n, len(c.entries))
	}
	return c, nil
}

func (c *EpochCache) flushLocked() error {
	var b strings.Builder
	fmt.Fprintf(&b, "%d\n%d\n", epochCacheVersion, len(c.entries))
	for _, e := range c.entries {
		fmt.Fprintf(&b, "%d %d\n", e.Epoch, e.StartOffset)
	}
	return writeFileAtomic(c.path, []byte(b.String()))
}

// Assign records that offsets from startOffset on were written in epoch. It is
// a no-op if epoch is not newer than the latest entry.
func (c *EpochCache) Assign(epoch int32, startOffset int64) error {
	if epoch < 0 {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if n := len(c.entries); n > 0 {
		last := c.entries[n-1]
		if epoch <= last.Epoch {
			return nil
		}
		if startOffset < last.StartOffset {
			return fmt.Errorf("epoch cache: epoch %d start %d is before epoch %d start %d",
				epoch, startOffset, last.Epoch, last.StartOffset)
		}
	}
	c.entries = append(c.entries, EpochEntry{Epoch: epoch, StartOffset: startOffset})
	return c.flushLocked()
}

// LatestEpoch returns the newest epoch, or -1 when empty.
func (c *EpochCache) LatestEpoch() int32 {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.entries) == 0 {
		return -1
	}
	return c.entries[len(c.entries)-1].Epoch
}

// EndOffsetFor returns, for the requested epoch, the largest known epoch <=
// requested and the offset where it ends (the start of the next epoch, or
// logEndOffset if it is the latest). It returns (-1, -1) if requested is
// older than every known epoch.
//
// This is the Kafka OffsetForLeaderEpoch rule: a follower whose last epoch is
// E truncates to min(its LEO, end offset of E on the leader).
func (c *EpochCache) EndOffsetFor(requested int32, logEndOffset int64) (int32, int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	idx := -1
	for i, e := range c.entries {
		if e.Epoch <= requested {
			idx = i
		} else {
			break
		}
	}
	if idx < 0 {
		return -1, -1
	}
	if idx == len(c.entries)-1 {
		return c.entries[idx].Epoch, logEndOffset
	}
	return c.entries[idx].Epoch, c.entries[idx+1].StartOffset
}

// TruncateFromEnd drops entries whose start offset is >= offset (called after
// the log is truncated to offset).
func (c *EpochCache) TruncateFromEnd(offset int64) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := len(c.entries)
	for n > 0 && c.entries[n-1].StartOffset >= offset {
		n--
	}
	if n == len(c.entries) {
		return nil
	}
	c.entries = c.entries[:n]
	return c.flushLocked()
}

// TruncateFromStart drops entries that end before offset (called when the
// log start moves forward). The entry covering offset is kept with its start
// moved up to offset.
func (c *EpochCache) TruncateFromStart(offset int64) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	keepFrom := 0
	for i, e := range c.entries {
		if e.StartOffset <= offset {
			keepFrom = i
		}
	}
	if len(c.entries) == 0 || (keepFrom == 0 && c.entries[0].StartOffset >= offset) {
		return nil
	}
	c.entries = append([]EpochEntry(nil), c.entries[keepFrom:]...)
	if c.entries[0].StartOffset < offset {
		c.entries[0].StartOffset = offset
	}
	return c.flushLocked()
}

// Reset replaces all entries (used when a replica bootstraps from a leader).
func (c *EpochCache) Reset(entries []EpochEntry) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.entries = append([]EpochEntry(nil), entries...)
	return c.flushLocked()
}

// Entries returns a copy of all entries.
func (c *EpochCache) Entries() []EpochEntry {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]EpochEntry(nil), c.entries...)
}

// EntriesInRange returns the entries relevant to offsets [from, to]: the entry
// covering from (start clamped to from) and all entries starting in (from, to].
func (c *EpochCache) EntriesInRange(from, to int64) []EpochEntry {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []EpochEntry
	for i, e := range c.entries {
		end := int64(1<<63 - 1)
		if i+1 < len(c.entries) {
			end = c.entries[i+1].StartOffset
		}
		if end <= from || e.StartOffset > to {
			continue
		}
		if e.StartOffset < from {
			e.StartOffset = from
		}
		out = append(out, e)
	}
	return out
}
