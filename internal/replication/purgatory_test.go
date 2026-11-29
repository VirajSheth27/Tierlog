package replication

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

func TestPurgatoryReleasesInOrder(t *testing.T) {
	p := NewPurgatory(0)
	results := make([]error, 3)
	var wg sync.WaitGroup
	for i, need := range []int64{5, 2, 9} {
		wg.Add(1)
		go func(i int, need int64) {
			defer wg.Done()
			results[i] = p.Wait(context.Background(), need)
		}(i, need)
	}
	waitLen(t, p, 3)
	p.Advance(3) // releases need=2 only
	waitLen(t, p, 2)
	p.Advance(6) // releases need=5
	waitLen(t, p, 1)
	p.Advance(10)
	wg.Wait()
	for i, err := range results {
		if err != nil {
			t.Fatalf("waiter %d: %v", i, err)
		}
	}
}

func TestPurgatoryAlreadySatisfied(t *testing.T) {
	p := NewPurgatory(10)
	if err := p.Wait(context.Background(), 9); err != nil {
		t.Fatal(err)
	}
}

func TestPurgatoryTimeoutRemovesWaiter(t *testing.T) {
	p := NewPurgatory(0)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := p.Wait(ctx, 5); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("got %v", err)
	}
	if p.Len() != 0 {
		t.Fatal("timed-out waiter left in heap")
	}
}

func TestPurgatoryFailAll(t *testing.T) {
	p := NewPurgatory(0)
	done := make(chan error)
	go func() { done <- p.Wait(context.Background(), 1) }()
	waitLen(t, p, 1)
	p.FailAll(ErrNotLeader)
	if err := <-done; !errors.Is(err, ErrNotLeader) {
		t.Fatalf("got %v", err)
	}
	if err := p.Wait(context.Background(), 0); !errors.Is(err, ErrNotLeader) {
		t.Fatal("failed purgatory must reject new waiters")
	}
	p.Reset(5)
	if err := p.Wait(context.Background(), 4); err != nil {
		t.Fatal(err)
	}
}

func waitLen(t *testing.T, p *Purgatory, n int) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for p.Len() != n {
		if time.Now().After(deadline) {
			t.Fatalf("purgatory len %d, want %d", p.Len(), n)
		}
		time.Sleep(time.Millisecond)
	}
}
