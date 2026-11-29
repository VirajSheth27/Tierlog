package controller

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"sort"
	"sync"
	"time"

	pb "tierlog/gen/tierlog/v1"
)

// The group coordinator runs on the controller leader. Membership is soft
// state (rebuilt after a controller failover by members re-joining); the
// generation and committed offsets are replicated through Raft.
//
// Rebalance protocol ("stop the world"):
//  1. A join from a new member (or a changed subscription, a leave or an
//     expired session) starts a rebalance round.
//  2. Members learn about it from their next heartbeat
//     (REBALANCE_IN_PROGRESS) and re-join. Each JoinGroup call blocks.
//  3. When every known member has joined, or the rebalance timeout passes
//     (stragglers are removed), the coordinator bumps the generation through
//     Raft, computes a range assignment and answers all waiting joins.
type coordinator struct {
	c  *Controller
	mu sync.Mutex
	g  map[string]*groupState
}

type groupState struct {
	name       string
	generation int32
	members    map[string]*member
	stable     bool
	round      *round
}

type member struct {
	id             string
	topics         []string
	sessionTimeout time.Duration
	lastSeen       time.Time
	assignment     []*pb.PartitionAssignment
}

type round struct {
	joined   map[string]bool
	deadline time.Time
	done     chan struct{}
	err      error
}

var errNotLeaderAnymore = errors.New("controller lost leadership during rebalance")

func newCoordinator(c *Controller) *coordinator {
	return &coordinator{c: c, g: map[string]*groupState{}}
}

// reset drops all soft state (on leadership change).
func (co *coordinator) reset() {
	co.mu.Lock()
	defer co.mu.Unlock()
	for _, g := range co.g {
		if g.round != nil {
			g.round.err = errNotLeaderAnymore
			close(g.round.done)
		}
	}
	co.g = map[string]*groupState{}
}

func (co *coordinator) groupLocked(name string) *groupState {
	g, ok := co.g[name]
	if !ok {
		gen, _ := co.c.fsm.GroupInfo(name)
		g = &groupState{name: name, generation: gen, members: map[string]*member{}}
		co.g[name] = g
	}
	return g
}

func (co *coordinator) rebalanceTimeout() time.Duration { return co.c.cfg.GroupSessionTimeout }

// startRoundLocked begins a rebalance round if none is running.
func (co *coordinator) startRoundLocked(g *groupState) *round {
	if g.round == nil {
		g.stable = false
		g.round = &round{joined: map[string]bool{}, deadline: time.Now().Add(co.rebalanceTimeout()), done: make(chan struct{})}
		go co.roundTimer(g.name, g.round)
	}
	return g.round
}

func (co *coordinator) roundTimer(group string, r *round) {
	t := time.NewTimer(time.Until(r.deadline))
	defer t.Stop()
	select {
	case <-t.C:
		co.finishRound(group, r, true)
	case <-r.done:
	}
}

// join handles JoinGroup and blocks until the round completes.
func (co *coordinator) join(ctx context.Context, req *pb.JoinGroupRequest) (*pb.JoinGroupResponse, error) {
	topics := append([]string(nil), req.Topics...)
	sort.Strings(topics)
	session := time.Duration(req.SessionTimeoutMs) * time.Millisecond
	if session <= 0 {
		session = co.c.cfg.GroupSessionTimeout
	}
	id := req.MemberId
	if id == "" {
		var b [6]byte
		_, _ = rand.Read(b[:])
		id = req.Group + "-" + hex.EncodeToString(b[:])
	}
	co.mu.Lock()
	g := co.groupLocked(req.Group)
	m, ok := g.members[id]
	if !ok {
		m = &member{id: id}
		g.members[id] = m
	}
	m.topics, m.sessionTimeout, m.lastSeen = topics, session, time.Now()
	// Every join (new member, changed subscription, or a member re-joining
	// after a rebalance notice or an error) runs in a round, so all members
	// converge on one generation and one assignment.
	r := co.startRoundLocked(g)
	r.joined[id] = true
	complete := len(r.joined) >= len(g.members)
	co.mu.Unlock()
	if complete {
		co.finishRound(req.Group, r, false)
	}
	select {
	case <-r.done:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	if r.err != nil {
		return nil, r.err
	}
	co.mu.Lock()
	defer co.mu.Unlock()
	m, ok = g.members[id]
	if !ok {
		return &pb.JoinGroupResponse{Error: &pb.Error{Code: pb.ErrorCode_UNKNOWN_MEMBER, Message: "removed during rebalance"}}, nil
	}
	return &pb.JoinGroupResponse{MemberId: id, Generation: g.generation, Assignment: m.assignment}, nil
}

// finishRound completes a rebalance round: optionally drops members that did
// not re-join, bumps the generation durably and assigns partitions.
func (co *coordinator) finishRound(group string, r *round, timedOut bool) {
	co.mu.Lock()
	g, ok := co.g[group]
	if !ok || g.round != r {
		co.mu.Unlock()
		return
	}
	if timedOut {
		for id := range g.members {
			if !r.joined[id] {
				delete(g.members, id)
			}
		}
	}
	g.round = nil // later joins start a new round
	co.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	res, err := co.c.propose(ctx, &Command{Type: CmdBumpGroup, BumpGroup: &BumpGroupCmd{Group: group}})
	cancel()

	co.mu.Lock()
	defer co.mu.Unlock()
	if err != nil || res.Code != pb.ErrorCode_NONE {
		if err == nil {
			err = errors.New(res.Message)
		}
		r.err = err
		close(r.done)
		return
	}
	g.generation = res.Generation
	co.assignLocked(g)
	g.stable = true
	close(r.done)
	co.c.log.Info("consumer group rebalanced", "group", group, "generation", g.generation, "members", len(g.members))
}

// assignLocked computes a range assignment: for each topic, its partitions
// are split into contiguous ranges over the subscribed members (sorted by id).
func (co *coordinator) assignLocked(g *groupState) {
	byTopic := map[string][]string{}
	for id, m := range g.members {
		m.assignment = nil
		for _, t := range m.topics {
			byTopic[t] = append(byTopic[t], id)
		}
	}
	for topic, ids := range byTopic {
		sort.Strings(ids)
		n := int(co.c.fsm.TopicPartitions(topic))
		per, extra := n/len(ids), n%len(ids)
		next := 0
		for i, id := range ids {
			count := per
			if i < extra {
				count++
			}
			if count == 0 {
				continue
			}
			pa := &pb.PartitionAssignment{Topic: topic}
			for p := next; p < next+count; p++ {
				pa.Partitions = append(pa.Partitions, int32(p))
			}
			next += count
			g.members[id].assignment = append(g.members[id].assignment, pa)
		}
	}
}

// heartbeat handles GroupHeartbeat.
func (co *coordinator) heartbeat(req *pb.GroupHeartbeatRequest) *pb.Error {
	co.mu.Lock()
	defer co.mu.Unlock()
	g, ok := co.g[req.Group]
	if !ok {
		return &pb.Error{Code: pb.ErrorCode_UNKNOWN_MEMBER, Message: "unknown group (controller failover?)"}
	}
	m, ok := g.members[req.MemberId]
	if !ok {
		return &pb.Error{Code: pb.ErrorCode_UNKNOWN_MEMBER, Message: "unknown member"}
	}
	m.lastSeen = time.Now()
	if g.round != nil || !g.stable || req.Generation != g.generation {
		return &pb.Error{Code: pb.ErrorCode_REBALANCE_IN_PROGRESS, Message: "re-join the group"}
	}
	return nil
}

// leave removes a member and rebalances the rest.
func (co *coordinator) leave(req *pb.LeaveGroupRequest) {
	co.mu.Lock()
	g, ok := co.g[req.Group]
	if !ok {
		co.mu.Unlock()
		return
	}
	delete(g.members, req.MemberId)
	if len(g.members) > 0 {
		co.startRoundLocked(g)
	} else {
		g.stable = false
	}
	co.mu.Unlock()
}

// checkGeneration verifies that a committing member belongs to the current
// generation.
func (co *coordinator) checkGeneration(group, memberID string, gen int32) *pb.Error {
	if gen < 0 {
		return nil // manually assigned consumer
	}
	co.mu.Lock()
	defer co.mu.Unlock()
	g, ok := co.g[group]
	if !ok {
		return &pb.Error{Code: pb.ErrorCode_UNKNOWN_MEMBER, Message: "unknown group"}
	}
	if _, ok := g.members[memberID]; !ok {
		return &pb.Error{Code: pb.ErrorCode_UNKNOWN_MEMBER, Message: "unknown member"}
	}
	if gen != g.generation {
		return &pb.Error{Code: pb.ErrorCode_ILLEGAL_GENERATION, Message: "stale generation"}
	}
	return nil
}

// expireSessions removes members whose heartbeats stopped.
func (co *coordinator) expireSessions(now time.Time) {
	co.mu.Lock()
	defer co.mu.Unlock()
	for _, g := range co.g {
		removed := false
		for id, m := range g.members {
			if now.Sub(m.lastSeen) > m.sessionTimeout {
				delete(g.members, id)
				removed = true
				co.c.log.Info("consumer group member expired", "group", g.name, "member", id)
			}
		}
		if removed && len(g.members) > 0 {
			co.startRoundLocked(g)
		}
	}
}

// describe returns the members and their assignments.
func (co *coordinator) describe(group string) []*pb.GroupMember {
	co.mu.Lock()
	defer co.mu.Unlock()
	g, ok := co.g[group]
	if !ok {
		return nil
	}
	var out []*pb.GroupMember
	for id, m := range g.members {
		out = append(out, &pb.GroupMember{MemberId: id, Assignment: m.assignment})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].MemberId < out[j].MemberId })
	return out
}
