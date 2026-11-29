package consumer

import (
	"context"
	"errors"
	"sync/atomic"
	"time"

	"tierlog/client"
	pb "tierlog/gen/tierlog/v1"
)

// groupState is the consumer's view of its group membership.
type groupState struct {
	ctrl       *client.ControllerClient
	memberID   atomic.Value // string
	generation atomic.Int32
	needJoin   atomic.Bool
	joining    atomic.Bool
	lastCommit time.Time
	stop       chan struct{}
	done       chan struct{}
}

func (c *Consumer) startGroup() error {
	if len(c.cfg.Topics) == 0 {
		return errors.New("consumer: Group requires Topics")
	}
	if c.cfg.SessionTimeout <= 0 {
		c.cfg.SessionTimeout = 10 * time.Second
	}
	if c.cfg.HeartbeatInterval <= 0 {
		c.cfg.HeartbeatInterval = time.Second
	}
	if c.cfg.AutoCommitInterval <= 0 {
		c.cfg.AutoCommitInterval = time.Second
	}
	addrs := c.cfg.Controllers
	if len(addrs) == 0 {
		addrs = c.meta.ControllerAddrs()
	}
	if len(addrs) == 0 {
		return errors.New("consumer: no controller addresses for the group coordinator")
	}
	g := &groupState{ctrl: client.NewControllerClient(c.pool, addrs), stop: make(chan struct{}), done: make(chan struct{})}
	// A join blocks until the rebalance completes (bounded by the
	// coordinator's rebalance timeout).
	g.ctrl.AttemptTimeout = c.cfg.SessionTimeout + 15*time.Second
	g.memberID.Store("")
	g.generation.Store(-1)
	g.needJoin.Store(true)
	c.group = g
	go c.heartbeatLoop()
	return nil
}

// MemberID returns this consumer's group member id ("" before joining).
func (c *Consumer) MemberID() string {
	if c.group == nil {
		return ""
	}
	return c.group.memberID.Load().(string)
}

// Generation returns the group generation of the current assignment (-1 if none).
func (c *Consumer) Generation() int32 {
	if c.group == nil {
		return -1
	}
	return c.group.generation.Load()
}

func rejoinNeeded(err error) bool {
	switch client.CodeOf(err) {
	case pb.ErrorCode_REBALANCE_IN_PROGRESS, pb.ErrorCode_ILLEGAL_GENERATION, pb.ErrorCode_UNKNOWN_MEMBER:
		return true
	}
	return false
}

// groupPoll runs before each Poll: (re)join if needed, then auto-commit.
func (c *Consumer) groupPoll(ctx context.Context) error {
	g := c.group
	if g.needJoin.Load() {
		if err := c.rejoin(ctx); err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			// Coordinator unavailable (e.g. controller election): try again next Poll.
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(200 * time.Millisecond):
			}
			return nil
		}
	}
	if !c.cfg.DisableAutoCommit && time.Since(g.lastCommit) >= c.cfg.AutoCommitInterval {
		_ = c.Commit(ctx)
	}
	return nil
}

// rejoin commits current positions (so the next owner continues from
// there), joins the group and adopts the new assignment, starting each
// partition at its committed offset.
func (c *Consumer) rejoin(ctx context.Context) error {
	g := c.group
	if !c.cfg.DisableAutoCommit && g.generation.Load() >= 0 {
		_ = c.Commit(ctx)
	}
	g.joining.Store(true)
	defer g.joining.Store(false)
	var resp *pb.JoinGroupResponse
	err := g.ctrl.Call(ctx, func(ctx context.Context, cl pb.ControllerServiceClient) (*pb.Error, string, error) {
		r, err := cl.JoinGroup(ctx, &pb.JoinGroupRequest{Group: c.cfg.Group, MemberId: c.MemberID(),
			Topics: c.cfg.Topics, SessionTimeoutMs: int32(c.cfg.SessionTimeout / time.Millisecond)})
		if err != nil {
			return nil, "", err
		}
		resp = r
		return r.Error, r.LeaderHint, nil
	})
	if err != nil {
		if client.CodeOf(err) == pb.ErrorCode_UNKNOWN_MEMBER {
			g.memberID.Store("")
		}
		return err
	}
	var tps []TopicPartition
	for _, a := range resp.Assignment {
		for _, p := range a.Partitions {
			tps = append(tps, TopicPartition{Topic: a.Topic, Partition: p})
		}
	}
	committed, err := c.fetchCommitted(ctx, tps)
	if err != nil {
		return err
	}
	c.Assign(tps...)
	c.mu.Lock()
	for _, tp := range tps {
		if off, ok := committed[tp]; ok {
			c.positions[tp] = off
		} else {
			delete(c.positions, tp) // start per AutoOffsetReset
		}
	}
	c.mu.Unlock()
	g.memberID.Store(resp.MemberId)
	g.generation.Store(resp.Generation)
	g.lastCommit = time.Now()
	g.needJoin.Store(false)
	return nil
}

func (c *Consumer) fetchCommitted(ctx context.Context, tps []TopicPartition) (map[TopicPartition]int64, error) {
	out := map[TopicPartition]int64{}
	if len(tps) == 0 {
		return out, nil
	}
	req := &pb.FetchOffsetsRequest{Group: c.cfg.Group}
	for _, tp := range tps {
		req.Partitions = append(req.Partitions, &pb.TopicPartition{Topic: tp.Topic, Partition: tp.Partition})
	}
	err := c.group.ctrl.Call(ctx, func(ctx context.Context, cl pb.ControllerServiceClient) (*pb.Error, string, error) {
		r, err := cl.FetchOffsets(ctx, req)
		if err != nil {
			return nil, "", err
		}
		for _, o := range r.Offsets {
			out[TopicPartition{Topic: o.Topic, Partition: o.Partition}] = o.Offset
		}
		return r.Error, r.LeaderHint, nil
	})
	return out, err
}

// Commit stores the current position of every assigned partition as the
// group's committed offset. It fails with ILLEGAL_GENERATION if a rebalance
// has handed the partitions to someone else meanwhile.
func (c *Consumer) Commit(ctx context.Context) error {
	g := c.group
	if g == nil {
		return errors.New("consumer: Commit requires a Group")
	}
	req := &pb.CommitOffsetsRequest{Group: c.cfg.Group, MemberId: c.MemberID(), Generation: g.generation.Load()}
	for _, tp := range c.Assignment() {
		if off, ok := c.Position(tp); ok {
			req.Offsets = append(req.Offsets, &pb.PartitionOffset{Topic: tp.Topic, Partition: tp.Partition, Offset: off})
		}
	}
	if len(req.Offsets) == 0 {
		g.lastCommit = time.Now()
		return nil
	}
	err := g.ctrl.Call(ctx, func(ctx context.Context, cl pb.ControllerServiceClient) (*pb.Error, string, error) {
		r, err := cl.CommitOffsets(ctx, req)
		if err != nil {
			return nil, "", err
		}
		return r.Error, r.LeaderHint, nil
	})
	if rejoinNeeded(err) {
		g.needJoin.Store(true)
	}
	if err == nil {
		g.lastCommit = time.Now()
	}
	return err
}

// heartbeatLoop keeps the membership alive and notices rebalances.
func (c *Consumer) heartbeatLoop() {
	g := c.group
	defer close(g.done)
	t := time.NewTicker(c.cfg.HeartbeatInterval)
	defer t.Stop()
	for {
		select {
		case <-g.stop:
			return
		case <-t.C:
		}
		if g.joining.Load() || c.MemberID() == "" || g.needJoin.Load() {
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), c.cfg.HeartbeatInterval*3)
		err := g.ctrl.Call(ctx, func(ctx context.Context, cl pb.ControllerServiceClient) (*pb.Error, string, error) {
			r, err := cl.GroupHeartbeat(ctx, &pb.GroupHeartbeatRequest{Group: c.cfg.Group,
				MemberId: c.MemberID(), Generation: g.generation.Load()})
			if err != nil {
				return nil, "", err
			}
			return r.Error, r.LeaderHint, nil
		})
		cancel()
		if rejoinNeeded(err) {
			g.needJoin.Store(true)
		}
	}
}

func (c *Consumer) closeGroup() error {
	g := c.group
	close(g.stop)
	<-g.done
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var err error
	if !c.cfg.DisableAutoCommit && g.generation.Load() >= 0 {
		err = c.Commit(ctx)
	}
	if id := c.MemberID(); id != "" {
		_ = g.ctrl.Call(ctx, func(ctx context.Context, cl pb.ControllerServiceClient) (*pb.Error, string, error) {
			r, err := cl.LeaveGroup(ctx, &pb.LeaveGroupRequest{Group: c.cfg.Group, MemberId: id})
			if err != nil {
				return nil, "", err
			}
			return r.Error, r.LeaderHint, nil
		})
	}
	return err
}
