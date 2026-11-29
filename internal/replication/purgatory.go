// Package replication holds the pieces of leader/follower replication that
// are independent of gRPC: the acks=all purgatory, HW computation and (in
// later milestones) the follower fetcher.
package replication

import (
	"container/heap"
	"context"
	"errors"
	"sync"
)

// ErrNotLeader is delivered to waiters when the partition stops being led by
// this broker.
var ErrNotLeader = errors.New("replication: no longer leader")

// Purgatory parks acks=all produce requests until the high watermark passes
// their last offset. Waiters are kept in a min-heap keyed by the offset the HW
// must exceed, so each HW advance only touches satisfied waiters.
type Purgatory struct {
	mu      sync.Mutex
	hw      int64
	waiters waiterHeap
	failed  error // set by FailAll until Reset
}

type waiter struct {
	need int64 // satisfied once hw > need
	done chan error
	idx  int
}

type waiterHeap []*waiter

func (h waiterHeap) Len() int           { return len(h) }
func (h waiterHeap) Less(i, j int) bool { return h[i].need < h[j].need }
func (h waiterHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i]; h[i].idx = i; h[j].idx = j }
func (h *waiterHeap) Push(x any)        { w := x.(*waiter); w.idx = len(*h); *h = append(*h, w) }
func (h *waiterHeap) Pop() any {
	old := *h
	w := old[len(old)-1]
	old[len(old)-1] = nil
	*h = old[:len(old)-1]
	w.idx = -1
	return w
}

// NewPurgatory returns a purgatory whose current HW is hw.
func NewPurgatory(hw int64) *Purgatory { return &Purgatory{hw: hw} }

// Wait blocks until the HW is greater than lastOffset, the context ends, or the
// purgatory is failed (leadership lost).
func (p *Purgatory) Wait(ctx context.Context, lastOffset int64) error {
	p.mu.Lock()
	if p.failed != nil {
		err := p.failed
		p.mu.Unlock()
		return err
	}
	if p.hw > lastOffset {
		p.mu.Unlock()
		return nil
	}
	w := &waiter{need: lastOffset, done: make(chan error, 1)}
	heap.Push(&p.waiters, w)
	p.mu.Unlock()

	select {
	case err := <-w.done:
		return err
	case <-ctx.Done():
		p.mu.Lock()
		if w.idx >= 0 {
			heap.Remove(&p.waiters, w.idx)
		}
		p.mu.Unlock()
		select {
		case err := <-w.done: // completed concurrently
			return err
		default:
		}
		return ctx.Err()
	}
}

// Advance records a new HW and releases every satisfied waiter.
func (p *Purgatory) Advance(hw int64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if hw > p.hw {
		p.hw = hw
	}
	for p.waiters.Len() > 0 && p.waiters[0].need < p.hw {
		w := heap.Pop(&p.waiters).(*waiter)
		w.done <- nil
	}
}

// FailAll releases every waiter with err and makes future Waits fail until Reset.
func (p *Purgatory) FailAll(err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.failed = err
	for p.waiters.Len() > 0 {
		w := heap.Pop(&p.waiters).(*waiter)
		w.done <- err
	}
}

// Reset re-arms the purgatory (on becoming leader) with the current HW.
func (p *Purgatory) Reset(hw int64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.failed = nil
	p.hw = hw
}

// Len returns the number of parked waiters.
func (p *Purgatory) Len() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.waiters.Len()
}
