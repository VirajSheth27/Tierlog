package broker

import (
	"context"
	"errors"
	"time"

	"tierlog/client"
	pb "tierlog/gen/tierlog/v1"
	"tierlog/internal/metrics"
	"tierlog/internal/storage"
)

const (
	replicaFetchMaxBytes = 1 << 20
	replicaFetchMaxWait  = 500 * time.Millisecond
	fetcherBackoff       = 200 * time.Millisecond
)

// startFetcherLocked (re)starts the follower fetcher for p in its current
// leader epoch. Caller holds b.mu.
func (b *Broker) startFetcher(p *Partition) {
	b.stopFetcher(p)
	v := p.view()
	if v.isLeader || v.leader < 0 {
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	p.mu.Lock()
	p.fetcherCancel, p.fetcherDone = cancel, done
	p.mu.Unlock()
	go func() {
		defer close(done)
		b.runFetcher(ctx, p, v.leader, v.leaderEpoch)
	}()
}

// stopFetcher stops p's fetcher (if any) and waits for it to exit.
func (b *Broker) stopFetcher(p *Partition) {
	p.mu.Lock()
	cancel, done := p.fetcherCancel, p.fetcherDone
	p.fetcherCancel, p.fetcherDone = nil, nil
	p.mu.Unlock()
	if cancel != nil {
		cancel()
		<-done
	}
}

// runFetcher pulls data from the leader for one partition until ctx is
// cancelled (role or epoch change) or the broker stops.
func (b *Broker) runFetcher(ctx context.Context, p *Partition, leader int32, epoch int32) {
	log := b.log.With("topic", p.Topic, "partition", p.Partition, "leader", leader, "leader_epoch", epoch)
	log.Info("follower fetcher started")
	defer log.Info("follower fetcher stopped")
	backoff := func() bool {
		select {
		case <-ctx.Done():
			return false
		case <-b.stopCh:
			return false
		case <-time.After(fetcherBackoff):
			return true
		}
	}
	for {
		select {
		case <-ctx.Done():
			return
		case <-b.stopCh:
			return
		default:
		}
		info, ok := b.meta.Load().Brokers[leader]
		if !ok {
			if !backoff() {
				return
			}
			continue
		}
		bc, err := b.peerPool.Broker(info.Addr)
		if err != nil {
			if !backoff() {
				return
			}
			continue
		}
		offset := p.log.LogEndOffset()
		lastEpoch := p.log.LatestEpoch()
		fctx, cancel := context.WithTimeout(ctx, replicaFetchMaxWait+5*time.Second)
		resp, err := bc.Fetch(fctx, &pb.FetchRequest{
			Topic: p.Topic, Partition: p.Partition, Offset: offset, MaxBytes: replicaFetchMaxBytes,
			CurrentLeaderEpoch: epoch, ReplicaId: b.id, LastFetchedEpoch: lastEpoch,
			MaxWaitMs: int32(replicaFetchMaxWait / time.Millisecond),
		})
		cancel()
		if err != nil {
			if ctx.Err() == nil {
				log.Debug("replica fetch failed", "err", err)
			}
			if !backoff() {
				return
			}
			continue
		}
		if perr := client.FromProto(resp.Error); perr != nil {
			switch client.CodeOf(perr) {
			case pb.ErrorCode_OFFSET_OUT_OF_RANGE:
				if resp.LogEndOffset < offset {
					// We are ahead of the leader: drop what it does not have.
					n, terr := p.truncateAsFollower(resp.LogEndOffset, epoch)
					log.Warn("truncated to leader log end", "offset", resp.LogEndOffset, "bytes", n, "err", terr)
					continue
				}
			case pb.ErrorCode_OFFSET_MOVED_TO_TIERED:
				// We need data the leader only has in object storage (new or
				// wiped replica, or one that fell far behind). Do not copy the
				// tiered history: restart our log at the leader's local start.
				bctx, bcancel := context.WithTimeout(ctx, 10*time.Second)
				epochs := b.bootstrapEpochs(bctx, p, resp.LocalStartOffset)
				bcancel()
				if err := p.bootstrapFromLeader(resp.LocalStartOffset, epochs, epoch); err != nil {
					log.Warn("bootstrap from leader failed", "err", err)
				} else {
					log.Info("bootstrapped replica at the leader's local log start; tiered history is not copied",
						"local_start", resp.LocalStartOffset, "seeded_epochs", len(epochs))
				}
				continue
			case pb.ErrorCode_NOT_LEADER, pb.ErrorCode_FENCED_LEADER_EPOCH, pb.ErrorCode_UNKNOWN_LEADER_EPOCH,
				pb.ErrorCode_UNKNOWN_TOPIC_OR_PARTITION:
				b.requestMetadataRefresh()
			}
			log.Debug("replica fetch error", "err", perr)
			if !backoff() {
				return
			}
			continue
		}
		if d := resp.DivergingEpoch; d != nil {
			target := b.divergenceTarget(p, d)
			n, err := p.truncateAsFollower(target, epoch)
			log.Warn("log diverged from leader; truncated", "diverging_epoch", d.Epoch,
				"leader_end_offset", d.EndOffset, "truncate_to", target, "bytes_removed", n, "err", err)
			if err != nil && !errors.Is(err, errNotLeader) && !backoff() {
				return
			}
			continue
		}
		if _, err := p.appendAsFollower(resp.Records, epoch, resp.HighWatermark); err != nil {
			if errors.Is(err, errNotLeader) {
				return // role changed; a new fetcher will be started if needed
			}
			log.Error("follower append failed", "err", err)
			if errors.Is(err, storage.ErrNonContiguous) {
				continue // log moved under us (truncation); refetch from the new LEO
			}
			if !backoff() {
				return
			}
			continue
		}
		if n := len(resp.Records); n > 0 {
			b.m.ReplicaFetchedBytes.WithLabelValues(p.Topic, metrics.P(p.Partition)).Add(float64(n))
		}
	}
}

// divergenceTarget computes where to truncate after the leader reports that
// our log diverges: the smaller of the leader's end offset for the diverging
// epoch and our own end offset for that epoch (the Kafka KIP-101/KIP-279
// rule). The next fetch re-checks with our new last epoch, so repeated
// rounds converge on the exact divergence point.
func (b *Broker) divergenceTarget(p *Partition, d *pb.DivergingEpoch) int64 {
	target := d.EndOffset
	if d.Epoch < 0 || target < 0 {
		return p.log.LocalStartOffset()
	}
	if _, ownEnd := p.log.EndOffsetForEpoch(d.Epoch); ownEnd >= 0 && ownEnd < target {
		target = ownEnd
	}
	if leo := p.log.LogEndOffset(); target > leo {
		target = leo
	}
	return target
}

// requestMetadataRefresh asks the controller link to pull metadata soon
// (rate limited to one in flight).
func (b *Broker) requestMetadataRefresh() {
	if b.ctrl == nil || !b.refreshing.CompareAndSwap(false, true) {
		return
	}
	go func() {
		defer b.refreshing.Store(false)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := b.refreshMetadata(ctx); err != nil {
			b.log.Debug("metadata refresh failed", "err", err)
		}
		time.Sleep(100 * time.Millisecond)
	}()
}
