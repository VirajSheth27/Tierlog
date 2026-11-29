package client

import (
	"context"
	"errors"
	"sync"
	"time"

	pb "tierlog/gen/tierlog/v1"
)

// ControllerClient talks to the controller quorum. It remembers the current
// leader, follows NOT_CONTROLLER hints and rotates through the configured
// addresses when a node is unreachable or an election is in progress.
type ControllerClient struct {
	pool *Pool
	// AttemptTimeout bounds one RPC attempt (default 5s). Group joins, which
	// block for a whole rebalance, need more.
	AttemptTimeout time.Duration

	mu     sync.Mutex
	addrs  []string
	leader string
	next   int
}

// NewControllerClient creates a client for the given controller gRPC addresses.
func NewControllerClient(pool *Pool, addrs []string) *ControllerClient {
	return &ControllerClient{pool: pool, addrs: append([]string(nil), addrs...)}
}

// Addrs returns the configured controller addresses.
func (c *ControllerClient) Addrs() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.addrs...)
}

func (c *ControllerClient) pick() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.leader != "" {
		return c.leader
	}
	if len(c.addrs) == 0 {
		return ""
	}
	a := c.addrs[c.next%len(c.addrs)]
	c.next++
	return a
}

func (c *ControllerClient) setLeader(addr string) {
	c.mu.Lock()
	c.leader = addr
	c.mu.Unlock()
}

// CallFunc performs one RPC and returns the response's error and leader hint.
type CallFunc func(ctx context.Context, cl pb.ControllerServiceClient) (*pb.Error, string, error)

// ErrNoController is returned when no controller leader could be reached.
var ErrNoController = errors.New("no controller leader reachable")

// Call runs fn against the controller leader until it gets an answer that is
// not NOT_CONTROLLER, the context ends, or attempts run out. Each attempt
// has perAttempt as its timeout.
func (c *ControllerClient) Call(ctx context.Context, fn CallFunc) error {
	perAttempt := c.AttemptTimeout
	if perAttempt <= 0 {
		perAttempt = 5 * time.Second
	}
	backoff := 50 * time.Millisecond
	var lastErr error = ErrNoController
	for attempt := 0; attempt < 40; attempt++ {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		addr := c.pick()
		if addr == "" {
			return ErrNoController
		}
		conn, err := c.pool.Get(addr)
		if err != nil {
			lastErr = err
			c.setLeader("")
			continue
		}
		actx, cancel := context.WithTimeout(ctx, perAttempt)
		perr, hint, err := fn(actx, pb.NewControllerServiceClient(conn))
		cancel()
		switch {
		case err != nil:
			lastErr = err
			c.setLeader("")
		case perr != nil && perr.Code == pb.ErrorCode_NOT_CONTROLLER:
			lastErr = &Error{Code: perr.Code, Message: perr.Message}
			if hint != "" && hint != addr && c.known(hint) {
				c.setLeader(hint)
				continue // redirect immediately
			}
			// No usable hint: the hint is an address we cannot reach (e.g. a
			// Docker-internal name seen from the host). Try the next
			// configured address right away.
			c.setLeader("")
			if hint != "" {
				continue
			}
		default:
			c.setLeader(addr)
			return FromProto(perr)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(backoff):
		}
		if backoff < time.Second {
			backoff *= 2
		}
	}
	return lastErr
}

// known reports whether addr is one of the configured controller addresses.
// Leader hints are only followed when they are: controllers advertise the
// address they are reached by inside their own network, which may not be
// reachable from this client.
func (c *ControllerClient) known(addr string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, a := range c.addrs {
		if a == addr {
			return true
		}
	}
	return false
}
