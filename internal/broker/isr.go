package broker

import (
	"context"
	"time"

	"tierlog/client"
	pb "tierlog/gen/tierlog/v1"
)

// checkISR looks for followers that have not caught up within
// ReplicaLagTimeMax and asks the controller to remove them from the ISR.
//
// The local ISR is only changed once the controller commits the change, so
// until then the HW is still computed over the old (larger) ISR. An isolated
// leader therefore cannot shrink the ISR to itself and keep acknowledging
// acks=all writes: the controller rejects requests with a stale leader epoch,
// and an unreachable controller commits nothing.
func (b *Broker) checkISR() {
	if b.ctrl == nil {
		return // standalone: the ISR is fixed
	}
	now := time.Now()
	for _, p := range b.snapshotPartitions() {
		req, out := p.shrinkCandidate(now, b.cfg.ReplicaLagTimeMax)
		if req == nil {
			continue
		}
		b.log.Warn("shrinking ISR", "topic", p.Topic, "partition", p.Partition,
			"out_of_sync", out, "new_isr", req.newISR, "leader_epoch", req.leaderEpoch)
		go b.alterISR(p, req)
	}
}

// proposeExpand is called after a follower fetch shows it caught up.
func (b *Broker) proposeExpand(p *Partition, req *alterRequest, follower int32) {
	if b.ctrl == nil {
		p.finishAlter(nil)
		return
	}
	b.log.Info("expanding ISR", "topic", p.Topic, "partition", p.Partition,
		"follower", follower, "new_isr", req.newISR, "leader_epoch", req.leaderEpoch)
	go b.alterISR(p, req)
}

// alterISR sends a conditional ISR change to the controller and applies the
// committed result.
func (b *Broker) alterISR(p *Partition, req *alterRequest) {
	ctx, cancel := context.WithTimeout(context.Background(), b.cfg.SessionTimeout)
	defer cancel()
	var resp *pb.AlterPartitionResponse
	err := b.controllerCall(ctx, func(ctx context.Context, cl pb.ControllerServiceClient) (*pb.Error, string, error) {
		r, err := cl.AlterPartition(ctx, &pb.AlterPartitionRequest{
			Topic: p.Topic, Partition: p.Partition, BrokerId: b.id,
			LeaderEpoch: req.leaderEpoch, PartitionEpoch: req.partitionEpoch, NewIsr: req.newISR,
		})
		if err != nil {
			return nil, "", err
		}
		resp = r
		return r.Error, r.LeaderHint, nil
	})
	if err != nil {
		p.finishAlter(nil)
		b.log.Warn("ISR change rejected", "topic", p.Topic, "partition", p.Partition,
			"new_isr", req.newISR, "err", err)
		switch client.CodeOf(err) {
		case pb.ErrorCode_NOT_LEADER, pb.ErrorCode_FENCED_LEADER_EPOCH, pb.ErrorCode_STALE_PARTITION_EPOCH:
			b.requestMetadataRefresh()
		}
		return
	}
	p.finishAlter(resp.Partition)
	b.log.Info("ISR change committed", "topic", p.Topic, "partition", p.Partition,
		"isr", resp.Partition.GetIsr(), "partition_epoch", resp.Partition.GetPartitionEpoch())
}
