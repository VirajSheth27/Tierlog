package broker

import (
	"context"
	"errors"
	"fmt"
	"hash/crc32"
	"sort"
	"time"

	"tierlog/client"
	pb "tierlog/gen/tierlog/v1"
	"tierlog/internal/failpoint"
	"tierlog/internal/metrics"
	"tierlog/internal/objstore"
	"tierlog/internal/storage"
	"tierlog/internal/tiered"
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// tierLoop periodically uploads eligible segments (as leader) and deletes
// local segments that are safely recorded in object storage (every replica).
func (b *Broker) tierLoop() {
	defer b.wg.Done()
	t := time.NewTicker(b.cfg.TierCheckInterval)
	defer t.Stop()
	for {
		select {
		case <-b.stopCh:
			return
		case <-t.C:
		}
		for _, p := range b.snapshotPartitions() {
			if b.stopped.Load() {
				return
			}
			if p.IsLeader() {
				b.maybeUpload(p)
			}
			b.maybeDeleteLocal(p)
		}
	}
}

// maybeUpload uploads, in order, every closed segment that lies entirely
// below the high watermark and beyond the remote end.
func (b *Broker) maybeUpload(p *Partition) {
	v := p.view()
	if !v.isLeader {
		return
	}
	hw := p.log.HighWatermark()
	for _, s := range p.log.Segments() {
		if s.Active || s.NextOffset == s.BaseOffset {
			break
		}
		remoteEnd, _, _ := p.tierState()
		if s.LastOffset() <= remoteEnd {
			continue // already tiered
		}
		if s.LastOffset() >= hw {
			break // not fully committed yet
		}
		if remoteEnd >= 0 && s.BaseOffset > remoteEnd+1 {
			b.log.Warn("gap between remote end and next local segment; not uploading",
				"topic", p.Topic, "partition", p.Partition, "remote_end", remoteEnd, "segment_base", s.BaseOffset)
			return
		}
		if err := b.uploadSegment(p, s, v.leaderEpoch); err != nil {
			return
		}
	}
}

// uploadSegment uploads one segment and records it in the controller. The
// local copy is only deleted later, once the commit is visible.
func (b *Broker) uploadSegment(p *Partition, s storage.SegmentInfo, epoch int32) error {
	start := time.Now()
	log := b.log.With("topic", p.Topic, "partition", p.Partition, "base", s.BaseOffset, "end", s.LastOffset())
	logBytes, idx, err := p.log.SegmentData(s.BaseOffset)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	key := tiered.SegmentKey(p.Topic, p.Partition, s.BaseOffset, s.LastOffset(), epoch)
	if err := tiered.Upload(ctx, b.store, b.fp, key, logBytes, idx); err != nil {
		b.m.TieredUploads.WithLabelValues(metrics.ResultError).Inc()
		log.Warn("segment upload failed", "err", err)
		return err
	}
	// A crash here leaves objects that nothing refers to (an orphan). The
	// segment is still local and is re-uploaded under a new key; the
	// controller deletes the orphan after the grace period.
	if err := b.fp.Inject(failpoint.TieredBeforeCommit); err != nil {
		return err
	}
	seg := &pb.RemoteSegment{BaseOffset: s.BaseOffset, EndOffset: s.LastOffset(), ObjectKey: key,
		SizeBytes: int64(len(logBytes)), Crc: crc32.Checksum(logBytes, castagnoli), MaxTimestampMs: s.MaxTimestamp}
	for _, e := range p.log.EpochEntries(s.BaseOffset, s.LastOffset()) {
		seg.Epochs = append(seg.Epochs, &pb.EpochEntry{Epoch: e.Epoch, StartOffset: e.StartOffset})
	}
	var resp *pb.CommitRemoteSegmentResponse
	err = b.controllerCall(ctx, func(ctx context.Context, cl pb.ControllerServiceClient) (*pb.Error, string, error) {
		r, err := cl.CommitRemoteSegment(ctx, &pb.CommitRemoteSegmentRequest{Topic: p.Topic, Partition: p.Partition,
			BrokerId: b.id, LeaderEpoch: epoch, Segment: seg})
		if err != nil {
			return nil, "", err
		}
		resp = r
		return r.Error, r.LeaderHint, nil
	})
	switch client.CodeOf(err) {
	case pb.ErrorCode_NONE:
		if err != nil {
			b.m.TieredUploads.WithLabelValues(metrics.ResultError).Inc()
			log.Warn("segment commit failed", "err", err)
			return err
		}
		p.setRemoteEnd(resp.RemoteEndOffset)
		b.m.TieredUploads.WithLabelValues(metrics.ResultSuccess).Inc()
		b.m.TieredUploadBytes.Add(float64(len(logBytes)))
		b.m.TieredUploadSeconds.Observe(time.Since(start).Seconds())
		log.Info("segment tiered", "key", key, "bytes", len(logBytes), "remote_end", resp.RemoteEndOffset)
		return nil
	case pb.ErrorCode_ALREADY_COMMITTED:
		// An earlier attempt was committed (its response was lost): our
		// fresh objects are duplicates.
		_ = b.store.Delete(ctx, key+tiered.LogSuffix)
		_ = b.store.Delete(ctx, key+tiered.IndexSuffix)
		if resp != nil {
			p.setRemoteEnd(resp.RemoteEndOffset)
		}
		b.m.TieredUploads.WithLabelValues(metrics.ResultAlreadyCommitted).Inc()
		return nil
	default:
		b.m.TieredUploads.WithLabelValues(metrics.ResultError).Inc()
		log.Warn("segment commit rejected", "err", err)
		switch client.CodeOf(err) {
		case pb.ErrorCode_NOT_LEADER, pb.ErrorCode_FENCED_LEADER_EPOCH:
			b.requestMetadataRefresh()
		}
		return err
	}
}

// maybeDeleteLocal deletes the oldest local segments that are either
// recorded in object storage (and older than the local retention period) or
// entirely below the retention log start offset.
//
// Invariant: a segment that has not been removed by retention is deleted only
// if its last offset is <= the remote end committed by the controller.
func (b *Broker) maybeDeleteLocal(p *Partition) {
	for {
		segs := p.log.Segments()
		if len(segs) < 2 {
			return
		}
		s := segs[0]
		remoteEnd, _, floor := p.tierState()
		expired := s.LastOffset() < floor
		tieredOld := s.LastOffset() <= remoteEnd &&
			time.Now().UnixMilli()-s.MaxTimestamp >= b.cfg.LocalRetention.Milliseconds()
		if !expired && !tieredOld {
			return
		}
		if err := b.fp.Inject(failpoint.TieredBeforeLocalDelete); err != nil {
			return
		}
		if err := p.log.DeleteOldestSegment(s.BaseOffset); err != nil {
			if !errors.Is(err, storage.ErrClosed) {
				b.log.Warn("local segment delete failed", "topic", p.Topic, "partition", p.Partition, "err", err)
			}
			return
		}
		b.m.LocalSegmentDeletes.Inc()
		b.log.Debug("deleted local segment", "topic", p.Topic, "partition", p.Partition,
			"base", s.BaseOffset, "end", s.LastOffset(), "remote_end", remoteEnd, "retention_expired", expired)
	}
}

// remoteSegments returns the partition's remote segment list, refreshed from
// the controller when the committed remote range has changed.
func (b *Broker) remoteSegments(ctx context.Context, p *Partition) ([]*pb.RemoteSegment, error) {
	p.mu.Lock()
	if p.remoteSegsEnd == p.remoteEnd && p.remoteSegsStart == p.remoteStart {
		segs := p.remoteSegs
		p.mu.Unlock()
		return segs, nil
	}
	p.mu.Unlock()
	if b.ctrl == nil {
		return nil, errors.New("no controller")
	}
	var segs []*pb.RemoteSegment
	err := b.controllerCall(ctx, func(ctx context.Context, cl pb.ControllerServiceClient) (*pb.Error, string, error) {
		r, err := cl.ListRemoteSegments(ctx, &pb.ListRemoteSegmentsRequest{Topic: p.Topic, Partition: p.Partition})
		if err != nil {
			return nil, "", err
		}
		segs = r.Segments
		return r.Error, r.LeaderHint, nil
	})
	if err != nil {
		return nil, err
	}
	end := int64(-1)
	for _, s := range segs {
		if s.State == pb.RemoteSegmentState_COMMITTED && s.EndOffset > end {
			end = s.EndOffset
		}
	}
	p.mu.Lock()
	if end > p.remoteEnd {
		p.remoteEnd = end
	}
	p.remoteSegs = segs
	p.remoteSegsEnd = p.remoteEnd
	p.remoteSegsStart = p.remoteStart
	p.mu.Unlock()
	return segs, nil
}

// remoteRead serves a consumer fetch for an offset below the local log start.
func (b *Broker) remoteRead(ctx context.Context, p *Partition, offset int64, maxBytes int, maxOffset int64) ([]byte, error) {
	if b.store == nil {
		return nil, fmt.Errorf("%w: offset %d (tiered storage disabled)", storage.ErrOffsetOutOfRange, offset)
	}
	_, remoteStart, floor := p.tierState()
	if remoteStart < 0 || offset < remoteStart || offset < floor {
		return nil, fmt.Errorf("%w: offset %d is below the log start", storage.ErrOffsetOutOfRange, offset)
	}
	segs, err := b.remoteSegments(ctx, p)
	if err != nil {
		return nil, err
	}
	seg := tiered.FindSegment(segs, offset)
	if seg == nil {
		return nil, fmt.Errorf("%w: offset %d not found in object storage", storage.ErrOffsetOutOfRange, offset)
	}
	data, err := b.reader.Read(ctx, seg, offset, maxBytes, maxOffset)
	if errors.Is(err, objstore.ErrNotFound) {
		// Our list is stale: retention removed the segment meanwhile.
		p.mu.Lock()
		p.remoteSegsEnd = -2
		p.mu.Unlock()
		return nil, fmt.Errorf("%w: offset %d was removed by retention", storage.ErrOffsetOutOfRange, offset)
	}
	return data, err
}

// bootstrapEpochs collects the leader-epoch entries recorded with remote
// segments below localStart, to seed a replica that starts at localStart.
func (b *Broker) bootstrapEpochs(ctx context.Context, p *Partition, localStart int64) []storage.EpochEntry {
	segs, err := b.remoteSegments(ctx, p)
	if err != nil {
		b.log.Warn("could not load remote epochs for bootstrap", "err", err)
		return nil
	}
	var out []storage.EpochEntry
	for _, s := range segs {
		for _, e := range s.Epochs {
			if e.StartOffset >= localStart {
				continue
			}
			if n := len(out); n > 0 && e.Epoch <= out[n-1].Epoch {
				continue
			}
			out = append(out, storage.EpochEntry{Epoch: e.Epoch, StartOffset: e.StartOffset})
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].StartOffset < out[j].StartOffset })
	return out
}

// remoteSizes returns (bytes, segments) of committed remote data, from the
// cached list (refreshed if stale).
func (b *Broker) remoteSizes(p *Partition) (int64, int) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	segs, err := b.remoteSegments(ctx, p)
	if err != nil {
		return 0, 0
	}
	var bytes int64
	n := 0
	for _, s := range segs {
		if s.State == pb.RemoteSegmentState_COMMITTED {
			bytes += s.SizeBytes
			n++
		}
	}
	return bytes, n
}
