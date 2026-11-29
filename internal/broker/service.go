package broker

import (
	"context"
	"errors"
	"time"

	pb "tierlog/gen/tierlog/v1"
	"tierlog/internal/metrics"
	"tierlog/internal/replication"
	"tierlog/internal/storage"
)

const (
	defaultProduceTimeout = 30 * time.Second
	defaultFetchMaxBytes  = 1 << 20
	maxFetchMaxBytes      = 16 << 20
	maxFetchWait          = 30 * time.Second
)

// service implements pb.BrokerServiceServer.
type service struct {
	pb.UnimplementedBrokerServiceServer
	b *Broker
}

func perr(code pb.ErrorCode, msg string) *pb.Error { return &pb.Error{Code: code, Message: msg} }

func (s *service) lookup(topic string, partition int32) (*Partition, *pb.Error) {
	p := s.b.Partition(TP{topic, partition})
	if p == nil {
		if _, ok := s.b.Metadata().Partitions[TP{topic, partition}]; ok {
			return nil, perr(pb.ErrorCode_NOT_LEADER, "partition not hosted on this broker")
		}
		return nil, perr(pb.ErrorCode_UNKNOWN_TOPIC_OR_PARTITION, "unknown topic or partition")
	}
	return p, nil
}

// stateError converts partition errors to protocol errors.
func stateError(err error) *pb.Error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, errNotLeader), errors.Is(err, replication.ErrNotLeader):
		return perr(pb.ErrorCode_NOT_LEADER, err.Error())
	case errors.Is(err, errFencedEpoch):
		return perr(pb.ErrorCode_FENCED_LEADER_EPOCH, err.Error())
	case errors.Is(err, errUnknownEpoch):
		return perr(pb.ErrorCode_UNKNOWN_LEADER_EPOCH, err.Error())
	case errors.Is(err, errNotEnoughISR):
		return perr(pb.ErrorCode_NOT_ENOUGH_REPLICAS, err.Error())
	case errors.Is(err, storage.ErrCorrupt):
		return perr(pb.ErrorCode_CORRUPT_MESSAGE, err.Error())
	case errors.Is(err, storage.ErrInvalidBatch):
		return perr(pb.ErrorCode_INVALID_REQUEST, err.Error())
	case errors.Is(err, storage.ErrOffsetOutOfRange), errors.Is(err, storage.ErrBelowLocalStart):
		return perr(pb.ErrorCode_OFFSET_OUT_OF_RANGE, err.Error())
	case errors.Is(err, context.DeadlineExceeded):
		return perr(pb.ErrorCode_REQUEST_TIMED_OUT, err.Error())
	default:
		return perr(pb.ErrorCode_INTERNAL, err.Error())
	}
}

// Produce appends record batches as leader. With acks=all the response waits
// until the high watermark covers the last appended offset.
func (s *service) Produce(ctx context.Context, req *pb.ProduceRequest) (*pb.ProduceResponse, error) {
	start := time.Now()
	acksLabel := "1"
	if req.Acks == -1 {
		acksLabel = "all"
	}
	defer func() { s.b.m.ProduceLatency.WithLabelValues(acksLabel).Observe(time.Since(start).Seconds()) }()

	if req.Acks != 1 && req.Acks != -1 {
		return &pb.ProduceResponse{Error: perr(pb.ErrorCode_INVALID_REQUEST, "acks must be 1 or -1 (all)")}, nil
	}
	p, e := s.lookup(req.Topic, req.Partition)
	if e != nil {
		return &pb.ProduceResponse{Error: e}, nil
	}
	info, epoch, err := p.appendAsLeader(req.Records, req.LeaderEpoch, req.Acks == -1)
	if err != nil {
		return &pb.ProduceResponse{Error: stateError(err), LeaderEpoch: epoch}, nil
	}
	s.b.m.ProduceRecords.WithLabelValues(req.Topic).Add(float64(info.NumRecords))
	s.b.m.ProduceBytes.WithLabelValues(req.Topic).Add(float64(info.Bytes))
	resp := &pb.ProduceResponse{BaseOffset: info.FirstOffset, LastOffset: info.LastOffset, LeaderEpoch: epoch}
	if req.Acks == -1 {
		timeout := time.Duration(req.TimeoutMs) * time.Millisecond
		if timeout <= 0 {
			timeout = defaultProduceTimeout
		}
		wctx, cancel := context.WithTimeout(ctx, timeout)
		defer cancel()
		if err := p.purgatory.Wait(wctx, info.LastOffset); err != nil {
			// The records were appended but are not (yet) committed. The
			// producer must treat this as a failure and retry.
			code := pb.ErrorCode_NOT_ENOUGH_REPLICAS_AFTER_APPEND
			if errors.Is(err, replication.ErrNotLeader) {
				code = pb.ErrorCode_NOT_LEADER
			}
			resp.Error = perr(code, err.Error())
		}
	}
	return resp, nil
}

// Fetch serves consumers (replica_id = -1) up to the high watermark.
func (s *service) Fetch(ctx context.Context, req *pb.FetchRequest) (*pb.FetchResponse, error) {
	if req.ReplicaId >= 0 {
		return &pb.FetchResponse{Error: perr(pb.ErrorCode_INVALID_REQUEST, "replica fetch is not supported yet")}, nil
	}
	start := time.Now()
	p, e := s.lookup(req.Topic, req.Partition)
	if e != nil {
		return &pb.FetchResponse{Error: e}, nil
	}
	maxBytes := int(req.MaxBytes)
	if maxBytes <= 0 {
		maxBytes = defaultFetchMaxBytes
	}
	if maxBytes > maxFetchMaxBytes {
		maxBytes = maxFetchMaxBytes
	}
	wait := time.Duration(req.MaxWaitMs) * time.Millisecond
	if wait > maxFetchWait {
		wait = maxFetchWait
	}
	deadline := time.Now().Add(wait)

	for {
		changed := p.changes() // grab before reading so no wake-up is missed
		v := p.view()
		resp := s.fillOffsets(p, v)
		if !v.isLeader {
			resp.Error = perr(pb.ErrorCode_NOT_LEADER, "not leader")
			return resp, nil
		}
		if req.CurrentLeaderEpoch >= 0 && req.CurrentLeaderEpoch != v.leaderEpoch {
			if req.CurrentLeaderEpoch < v.leaderEpoch {
				resp.Error = perr(pb.ErrorCode_FENCED_LEADER_EPOCH, "fenced leader epoch")
			} else {
				resp.Error = perr(pb.ErrorCode_UNKNOWN_LEADER_EPOCH, "unknown leader epoch")
			}
			return resp, nil
		}
		// Consumers never see data beyond the high watermark.
		data, err := p.log.Read(req.Offset, maxBytes, resp.HighWatermark)
		if err != nil {
			resp.Error = stateError(err)
			return resp, nil
		}
		if len(data) > 0 || wait <= 0 || time.Now().After(deadline) {
			resp.Records = data
			s.b.m.FetchBytes.WithLabelValues(req.Topic, metrics.SourceLocal, metrics.KindConsumer).Add(float64(len(data)))
			s.b.m.FetchLatency.WithLabelValues(metrics.SourceLocal).Observe(time.Since(start).Seconds())
			return resp, nil
		}
		timer := time.NewTimer(time.Until(deadline))
		select {
		case <-changed:
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		case <-s.b.stopCh:
			timer.Stop()
			resp.Error = perr(pb.ErrorCode_BROKER_NOT_AVAILABLE, "broker stopping")
			return resp, nil
		}
		timer.Stop()
	}
}

func (s *service) fillOffsets(p *Partition, v partitionView) *pb.FetchResponse {
	return &pb.FetchResponse{
		HighWatermark:    p.log.HighWatermark(),
		LogEndOffset:     p.log.LogEndOffset(),
		LogStartOffset:   p.log.LogStartOffset(),
		LocalStartOffset: p.log.LocalStartOffset(),
		LeaderEpoch:      v.leaderEpoch,
	}
}

// ListOffsets answers offset queries from the leader.
func (s *service) ListOffsets(_ context.Context, req *pb.ListOffsetsRequest) (*pb.ListOffsetsResponse, error) {
	p, e := s.lookup(req.Topic, req.Partition)
	if e != nil {
		return &pb.ListOffsetsResponse{Error: e}, nil
	}
	v := p.view()
	resp := &pb.ListOffsetsResponse{
		HighWatermark:    p.log.HighWatermark(),
		LogEndOffset:     p.log.LogEndOffset(),
		LogStartOffset:   p.log.LogStartOffset(),
		LocalStartOffset: p.log.LocalStartOffset(),
		LeaderEpoch:      v.leaderEpoch,
	}
	if !v.isLeader {
		resp.Error = perr(pb.ErrorCode_NOT_LEADER, "not leader")
		return resp, nil
	}
	if req.CurrentLeaderEpoch >= 0 && req.CurrentLeaderEpoch != v.leaderEpoch {
		resp.Error = perr(pb.ErrorCode_FENCED_LEADER_EPOCH, "leader epoch mismatch")
		return resp, nil
	}
	switch req.Spec {
	case pb.OffsetSpec_EARLIEST:
		resp.Offset = resp.LogStartOffset
	case pb.OffsetSpec_LATEST, pb.OffsetSpec_OFFSET_SPEC_UNSPECIFIED:
		resp.Offset = resp.HighWatermark
	case pb.OffsetSpec_LOCAL_START:
		resp.Offset = resp.LocalStartOffset
	case pb.OffsetSpec_TIMESTAMP:
		off, err := p.log.OffsetForTimestamp(req.TimestampMs)
		if err != nil {
			resp.Error = stateError(err)
			return resp, nil
		}
		if off > resp.HighWatermark {
			off = resp.HighWatermark
		}
		resp.Offset = off
	}
	return resp, nil
}

// Metadata returns this broker's view of the cluster.
func (s *service) Metadata(_ context.Context, req *pb.MetadataRequest) (*pb.MetadataResponse, error) {
	return s.b.Metadata().ToMetadataResponse(req.Topics), nil
}
