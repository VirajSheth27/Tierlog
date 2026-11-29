package broker

import (
	"context"
	"errors"
	"sync"
	"time"

	pb "tierlog/gen/tierlog/v1"
	"tierlog/internal/failpoint"
	"tierlog/internal/replication"
	"tierlog/internal/storage"
)

// replicaState is what a leader knows about one follower.
type replicaState struct {
	leo                int64     // follower's log end offset (its last fetch offset), -1 = unknown
	lastFetch          time.Time // time of the last fetch
	lastFetchLeaderLEO int64     // leader LEO at the time of the last fetch
	lastCaughtUp       time.Time // last time the follower had everything the leader had
}

// Partition is this broker's replica of one topic partition.
type Partition struct {
	TP
	self int32
	log  *storage.Log
	fp   *failpoint.Registry

	// mu guards the replica state below and serializes appends.
	mu             sync.Mutex
	isLeader       bool
	leader         int32
	leaderEpoch    int32
	partitionEpoch int32
	replicas       []int32
	isr            []int32
	minISR         int

	// Leader-only state.
	followers map[int32]*replicaState
	// pendingISR is a proposed ISR expansion not yet committed by the
	// controller. Its members already count for the HW ("maximal ISR"), so
	// the HW never advances past a replica that may become in-sync.
	pendingISR    []int32
	alterInFlight bool
	// epochStartOffset is the log end offset when this broker became leader:
	// a follower must reach it before joining the ISR.
	epochStartOffset int64
	becameLeaderAt   time.Time

	// Follower-only state: the running fetcher.
	fetcherCancel context.CancelFunc
	fetcherDone   chan struct{}

	// Tiered storage view, from committed controller state (metadata and
	// commit responses). Local deletion is gated on remoteEnd.
	remoteEnd       int64 // last offset recorded in object storage, -1 = none
	remoteStart     int64 // first readable remote offset, -1 = none
	logStartFloor   int64 // offsets below this were removed by retention
	remoteSegs      []*pb.RemoteSegment
	remoteSegsEnd   int64 // remoteEnd when remoteSegs was fetched (-2 = never)
	remoteSegsStart int64

	purgatory *replication.Purgatory

	// changed is closed (and replaced) whenever the log end or HW moves, to
	// wake long-polling fetches.
	notifyMu sync.Mutex
	changed  chan struct{}
}

func newPartition(tp TP, self int32, log *storage.Log, fp *failpoint.Registry) *Partition {
	return &Partition{
		TP: tp, self: self, log: log, fp: fp,
		leader: -1, leaderEpoch: -1, partitionEpoch: -1,
		followers: map[int32]*replicaState{},
		remoteEnd: -1, remoteStart: -1, remoteSegsEnd: -2,
		purgatory: replication.NewPurgatory(log.HighWatermark()),
		changed:   make(chan struct{}),
	}
}

func (p *Partition) signal() {
	p.notifyMu.Lock()
	close(p.changed)
	p.changed = make(chan struct{})
	p.notifyMu.Unlock()
}

func (p *Partition) changes() <-chan struct{} {
	p.notifyMu.Lock()
	defer p.notifyMu.Unlock()
	return p.changed
}

// applyState updates replica state from metadata and reports role changes.
func (p *Partition) applyState(st *pb.PartitionState, minISR int, now time.Time) (becameLeader, becameFollower bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if st.LeaderEpoch < p.leaderEpoch {
		return false, false // stale metadata
	}
	if st.LeaderEpoch == p.leaderEpoch && st.PartitionEpoch < p.partitionEpoch {
		return false, false // older than an ISR change we already applied
	}
	wasLeader, oldEpoch := p.isLeader, p.leaderEpoch
	if st.RemoteEndOffset > p.remoteEnd {
		p.remoteEnd = st.RemoteEndOffset
	}
	p.remoteStart = st.RemoteLogStartOffset
	p.logStartFloor = st.LogStartOffset
	p.log.SetRemoteLogStart(st.RemoteLogStartOffset)
	p.leader = st.Leader
	p.leaderEpoch = st.LeaderEpoch
	if st.PartitionEpoch != p.partitionEpoch {
		p.pendingISR = nil
	}
	p.partitionEpoch = st.PartitionEpoch
	p.replicas = append([]int32(nil), st.Replicas...)
	p.isr = append([]int32(nil), st.Isr...)
	p.minISR = minISR
	p.isLeader = st.Leader == p.self
	switch {
	case p.isLeader && (!wasLeader || oldEpoch != st.LeaderEpoch):
		p.followers = map[int32]*replicaState{}
		for _, id := range p.replicas {
			if id != p.self {
				// Followers get a full lag window from the moment we lead.
				p.followers[id] = &replicaState{leo: -1, lastCaughtUp: now}
			}
		}
		p.pendingISR = nil
		p.alterInFlight = false
		p.epochStartOffset = p.log.LogEndOffset()
		p.becameLeaderAt = now
		p.purgatory.Reset(p.log.HighWatermark())
		p.maybeAdvanceHWLocked()
		becameLeader = true
	case !p.isLeader && wasLeader:
		p.purgatory.FailAll(replication.ErrNotLeader)
		becameFollower = true
	case !p.isLeader && oldEpoch != st.LeaderEpoch:
		becameFollower = true
	}
	p.signal()
	return becameLeader, becameFollower
}

// hwMembersLocked returns the replicas the HW is computed over: the ISR plus
// any pending expansion.
func (p *Partition) hwMembersLocked() []int32 {
	members := append([]int32(nil), p.isr...)
	for _, id := range p.pendingISR {
		if !contains(members, id) {
			members = append(members, id)
		}
	}
	return members
}

// maybeAdvanceHWLocked recomputes HW = min LEO over the ISR (plus pending
// members) and wakes acks=all waiters. A member whose LEO is unknown holds
// the HW back.
func (p *Partition) maybeAdvanceHWLocked() {
	if !p.isLeader {
		return
	}
	hw := p.log.LogEndOffset()
	for _, id := range p.hwMembersLocked() {
		if id == p.self {
			continue
		}
		st, ok := p.followers[id]
		if !ok || st.leo < 0 {
			return
		}
		if st.leo < hw {
			hw = st.leo
		}
	}
	if hw <= p.log.HighWatermark() {
		return
	}
	if err := p.fp.Inject(failpoint.ReplicationBeforeHWAdvance); err != nil {
		return
	}
	newHW := p.log.SetHighWatermark(hw)
	p.purgatory.Advance(newHW)
	p.signal()
}

// partitionView is a consistent copy of the replica state.
type partitionView struct {
	isLeader       bool
	leader         int32
	leaderEpoch    int32
	partitionEpoch int32
	isr            []int32
	replicas       []int32
	minISR         int
}

func (p *Partition) view() partitionView {
	p.mu.Lock()
	defer p.mu.Unlock()
	return partitionView{isLeader: p.isLeader, leader: p.leader, leaderEpoch: p.leaderEpoch, partitionEpoch: p.partitionEpoch,
		isr: append([]int32(nil), p.isr...), replicas: append([]int32(nil), p.replicas...), minISR: p.minISR}
}

var (
	errNotLeader    = errors.New("not leader")
	errFencedEpoch  = errors.New("fenced leader epoch")
	errUnknownEpoch = errors.New("unknown leader epoch")
	errNotEnoughISR = errors.New("not enough in-sync replicas")
)

// checkEpochLocked validates a client-supplied leader epoch (-1 = unchecked).
func (p *Partition) checkEpochLocked(reqEpoch int32) error {
	if reqEpoch < 0 {
		return nil
	}
	if reqEpoch < p.leaderEpoch {
		return errFencedEpoch
	}
	if reqEpoch > p.leaderEpoch {
		return errUnknownEpoch
	}
	return nil
}

// appendAsLeader appends a produce request. For acks=all it refuses the write
// up front when the ISR is below min ISR.
func (p *Partition) appendAsLeader(records []byte, reqEpoch int32, acksAll bool) (storage.AppendInfo, int32, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.isLeader {
		return storage.AppendInfo{}, p.leaderEpoch, errNotLeader
	}
	if err := p.checkEpochLocked(reqEpoch); err != nil {
		return storage.AppendInfo{}, p.leaderEpoch, err
	}
	if acksAll && len(p.isr) < p.minISR {
		return storage.AppendInfo{}, p.leaderEpoch, errNotEnoughISR
	}
	info, err := p.log.AppendAsLeader(records, p.leaderEpoch)
	if err != nil {
		return info, p.leaderEpoch, err
	}
	p.signal()
	p.maybeAdvanceHWLocked()
	return info, p.leaderEpoch, nil
}

// isrSatisfied reports whether the committed ISR still meets min ISR (checked
// after an acks=all write reaches the HW).
func (p *Partition) isrSatisfied() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.isr) >= p.minISR
}

// alterRequest describes an ISR change the leader wants the controller to commit.
type alterRequest struct {
	newISR         []int32
	leaderEpoch    int32
	partitionEpoch int32
}

// recordFollowerFetch updates what the leader knows about a follower after a
// fetch at fetchOffset (= the follower's LEO). It returns an ISR expansion to
// propose, if the follower has caught up and is not yet in-sync.
func (p *Partition) recordFollowerFetch(id int32, fetchOffset int64, now time.Time) *alterRequest {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.isLeader {
		return nil
	}
	st, ok := p.followers[id]
	if !ok {
		if !contains(p.replicas, id) {
			return nil
		}
		st = &replicaState{leo: -1, lastCaughtUp: now}
		p.followers[id] = st
	}
	leo := p.log.LogEndOffset()
	// Kafka's rule: caught up now if the follower has everything; caught up
	// as of the previous fetch if it has what the leader had back then.
	if fetchOffset >= leo {
		st.lastCaughtUp = now
	} else if !st.lastFetch.IsZero() && fetchOffset >= st.lastFetchLeaderLEO && st.lastFetch.After(st.lastCaughtUp) {
		st.lastCaughtUp = st.lastFetch
	}
	st.leo = fetchOffset
	st.lastFetch = now
	st.lastFetchLeaderLEO = leo
	p.maybeAdvanceHWLocked()

	// ISR expansion: the follower holds everything up to the HW and at
	// least everything written before this leader epoch began.
	if !contains(p.isr, id) && !p.alterInFlight && fetchOffset >= p.log.HighWatermark() && fetchOffset >= p.epochStartOffset {
		newISR := append(append([]int32(nil), p.isr...), id)
		p.pendingISR = newISR
		p.alterInFlight = true
		return &alterRequest{newISR: newISR, leaderEpoch: p.leaderEpoch, partitionEpoch: p.partitionEpoch}
	}
	return nil
}

// shrinkCandidate returns an ISR shrink to propose when followers have lagged
// for longer than maxLag.
func (p *Partition) shrinkCandidate(now time.Time, maxLag time.Duration) (*alterRequest, []int32) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.isLeader || p.alterInFlight {
		return nil, nil
	}
	var keep, out []int32
	for _, id := range p.isr {
		if id == p.self {
			keep = append(keep, id)
			continue
		}
		st, ok := p.followers[id]
		last := p.becameLeaderAt
		if ok {
			last = st.lastCaughtUp
		}
		if now.Sub(last) > maxLag {
			out = append(out, id)
		} else {
			keep = append(keep, id)
		}
	}
	if len(out) == 0 {
		return nil, nil
	}
	p.alterInFlight = true
	return &alterRequest{newISR: keep, leaderEpoch: p.leaderEpoch, partitionEpoch: p.partitionEpoch}, out
}

// finishAlter applies the controller's answer to an ISR change. st is nil if
// the request failed.
func (p *Partition) finishAlter(st *pb.PartitionState) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.alterInFlight = false
	p.pendingISR = nil
	if st != nil && st.LeaderEpoch == p.leaderEpoch && st.PartitionEpoch > p.partitionEpoch {
		p.partitionEpoch = st.PartitionEpoch
		p.isr = append([]int32(nil), st.Isr...)
	}
	p.maybeAdvanceHWLocked()
	p.signal()
}

// replicaLags returns leader LEO minus each follower's LEO (leader only).
func (p *Partition) replicaLags() map[int32]int64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.isLeader {
		return nil
	}
	leo := p.log.LogEndOffset()
	out := map[int32]int64{}
	for id, st := range p.followers {
		if st.leo >= 0 {
			out[id] = leo - st.leo
		} else {
			out[id] = leo
		}
	}
	return out
}

// appendAsFollower appends fetched data if this replica is still a follower
// in fetchEpoch, and moves the HW up to min(leaderHW, LEO).
func (p *Partition) appendAsFollower(data []byte, fetchEpoch int32, leaderHW int64) (storage.AppendInfo, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.isLeader || p.leaderEpoch != fetchEpoch {
		return storage.AppendInfo{}, errNotLeader // role changed while fetching
	}
	var info storage.AppendInfo
	if len(data) > 0 {
		var err error
		if info, err = p.log.AppendAsFollower(data); err != nil {
			return info, err
		}
	}
	p.updateFollowerHWLocked(leaderHW)
	p.signal()
	return info, nil
}

func (p *Partition) updateFollowerHWLocked(leaderHW int64) {
	hw := leaderHW
	if leo := p.log.LogEndOffset(); hw > leo {
		hw = leo
	}
	if hw > p.log.HighWatermark() {
		p.log.SetHighWatermark(hw)
	}
}

// truncateAsFollower truncates the log to offset if still a follower in fetchEpoch.
func (p *Partition) truncateAsFollower(offset int64, fetchEpoch int32) (int64, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.isLeader || p.leaderEpoch != fetchEpoch {
		return 0, errNotLeader
	}
	if ls := p.log.LocalStartOffset(); offset < ls {
		offset = ls
	}
	n, err := p.log.TruncateTo(offset)
	p.signal()
	return n, err
}

func (p *Partition) close() error { return p.log.Close() }

// Log exposes the replica's log (read-only use in tests and tools).
func (p *Partition) Log() *storage.Log { return p.log }

// IsLeader reports whether this broker currently leads the partition.
func (p *Partition) IsLeader() bool { return p.view().isLeader }

// tierState returns the committed tiered-storage view.
func (p *Partition) tierState() (remoteEnd, remoteStart, logStartFloor int64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.remoteEnd, p.remoteStart, p.logStartFloor
}

// setRemoteEnd records a remote end confirmed by the controller.
func (p *Partition) setRemoteEnd(end int64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if end > p.remoteEnd {
		p.remoteEnd = end
	}
	if p.remoteStart < 0 && end >= 0 {
		// First tiered segment: older offsets are readable remotely from now on.
		p.remoteStart = p.logStartFloor
		p.log.SetRemoteLogStart(p.remoteStart)
	}
}

// bootstrapFromLeader restarts an empty log at the leader's local start
// offset (the data below it lives in object storage), if still a follower
// in fetchEpoch.
func (p *Partition) bootstrapFromLeader(localStart int64, epochs []storage.EpochEntry, fetchEpoch int32) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.isLeader || p.leaderEpoch != fetchEpoch {
		return errNotLeader
	}
	if err := p.log.TruncateFullyAndStartAt(localStart, epochs); err != nil {
		return err
	}
	p.log.SetRemoteLogStart(p.remoteStart)
	p.signal()
	return nil
}
