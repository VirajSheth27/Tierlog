package broker

import (
	"errors"
	"sync"

	pb "tierlog/gen/tierlog/v1"
	"tierlog/internal/failpoint"
	"tierlog/internal/replication"
	"tierlog/internal/storage"
)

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
	// followerLEO holds the last fetch offset reported by each follower
	// (leader only). Used to compute the HW in later milestones.
	followerLEO map[int32]int64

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
		followerLEO: map[int32]int64{},
		purgatory:   replication.NewPurgatory(log.HighWatermark()),
		changed:     make(chan struct{}),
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

// applyState updates replica state from metadata. It returns true if this
// broker became leader with a new epoch.
func (p *Partition) applyState(st *pb.PartitionState, minISR int) (becameLeader, becameFollower bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	wasLeader, oldEpoch := p.isLeader, p.leaderEpoch
	if st.LeaderEpoch < p.leaderEpoch {
		return false, false // stale metadata
	}
	p.leader = st.Leader
	p.leaderEpoch = st.LeaderEpoch
	p.partitionEpoch = st.PartitionEpoch
	p.replicas = append([]int32(nil), st.Replicas...)
	p.isr = append([]int32(nil), st.Isr...)
	p.minISR = minISR
	p.isLeader = st.Leader == p.self
	switch {
	case p.isLeader && (!wasLeader || oldEpoch != st.LeaderEpoch):
		p.followerLEO = map[int32]int64{}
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

// maybeAdvanceHWLocked recomputes HW = min LEO over the ISR and wakes acks=all
// waiters. Followers without a known LEO hold the HW back.
func (p *Partition) maybeAdvanceHWLocked() {
	if !p.isLeader {
		return
	}
	hw := p.log.LogEndOffset()
	for _, id := range p.isr {
		if id == p.self {
			continue
		}
		leo, ok := p.followerLEO[id]
		if !ok {
			return
		}
		if leo < hw {
			hw = leo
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

// state returns a consistent copy of the replica state.
type partitionView struct {
	isLeader    bool
	leader      int32
	leaderEpoch int32
	isr         []int32
	replicas    []int32
	minISR      int
}

func (p *Partition) view() partitionView {
	p.mu.Lock()
	defer p.mu.Unlock()
	return partitionView{isLeader: p.isLeader, leader: p.leader, leaderEpoch: p.leaderEpoch,
		isr: append([]int32(nil), p.isr...), replicas: append([]int32(nil), p.replicas...), minISR: p.minISR}
}

var (
	errNotLeader       = errors.New("not leader")
	errFencedEpoch     = errors.New("fenced leader epoch")
	errUnknownEpoch    = errors.New("unknown leader epoch")
	errNotEnoughISR    = errors.New("not enough in-sync replicas")
	errInvalidRequired = errors.New("invalid acks")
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

func (p *Partition) close() error { return p.log.Close() }
