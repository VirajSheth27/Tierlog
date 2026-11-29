package controller

import (
	"context"
	"errors"

	pb "tierlog/gen/tierlog/v1"
)

// service implements pb.ControllerServiceServer. Every mutating or metadata
// call is served by the leader only; followers reply NOT_CONTROLLER with a
// hint so clients can redirect.
type service struct {
	pb.UnimplementedControllerServiceServer
	c *Controller
}

func (s *service) notController() (*pb.Error, string) {
	return &pb.Error{Code: pb.ErrorCode_NOT_CONTROLLER, Message: "not the controller leader"}, s.c.LeaderGRPCAddr()
}

// errorOf converts a propose error or apply result into a protocol error.
func (s *service) errorOf(res *ApplyResult, err error) (*pb.Error, string) {
	if err != nil {
		if errors.Is(err, errNotController) {
			return s.notController()
		}
		return &pb.Error{Code: pb.ErrorCode_INTERNAL, Message: err.Error()}, ""
	}
	if res.Code != pb.ErrorCode_NONE {
		return &pb.Error{Code: res.Code, Message: res.Message}, ""
	}
	return nil, ""
}

func (s *service) RegisterBroker(ctx context.Context, req *pb.RegisterBrokerRequest) (*pb.RegisterBrokerResponse, error) {
	if !s.c.IsLeader() {
		e, hint := s.notController()
		return &pb.RegisterBrokerResponse{Error: e, LeaderHint: hint}, nil
	}
	b := req.Broker
	if b == nil {
		return &pb.RegisterBrokerResponse{Error: &pb.Error{Code: pb.ErrorCode_INVALID_REQUEST, Message: "missing broker"}}, nil
	}
	if cur, ok := s.c.fsm.Broker(b.Id); !ok || cur.Incarnation != b.Incarnation || cur.Addr != b.Addr ||
		cur.AdminAddr != b.AdminAddr || cur.ExternalAddr != b.ExternalAddr || cur.Fenced {
		res, err := s.c.propose(ctx, &Command{Type: CmdRegisterBroker, RegisterBroker: &BrokerRec{
			ID: b.Id, Addr: b.Addr, AdminAddr: b.AdminAddr, ExternalAddr: b.ExternalAddr, Incarnation: b.Incarnation}})
		if e, hint := s.errorOf(res, err); e != nil {
			return &pb.RegisterBrokerResponse{Error: e, LeaderHint: hint}, nil
		}
		s.c.log.Info("broker registered", "broker_id", b.Id, "addr", b.Addr, "incarnation", b.Incarnation)
	}
	s.c.recordHeartbeat(b.Id)
	return &pb.RegisterBrokerResponse{MetadataVersion: s.c.fsm.Version()}, nil
}

func (s *service) Heartbeat(_ context.Context, req *pb.HeartbeatRequest) (*pb.HeartbeatResponse, error) {
	if !s.c.IsLeader() {
		e, hint := s.notController()
		return &pb.HeartbeatResponse{Error: e, LeaderHint: hint}, nil
	}
	cur, ok := s.c.fsm.Broker(req.BrokerId)
	if !ok || cur.Incarnation != req.Incarnation || cur.Fenced {
		// Unknown, restarted or fenced: the broker must register again.
		return &pb.HeartbeatResponse{Fenced: true, MetadataVersion: s.c.fsm.Version()}, nil
	}
	s.c.recordHeartbeat(req.BrokerId)
	return &pb.HeartbeatResponse{MetadataVersion: s.c.fsm.Version()}, nil
}

func (s *service) GetMetadata(_ context.Context, _ *pb.GetMetadataRequest) (*pb.GetMetadataResponse, error) {
	if !s.c.IsLeader() {
		e, hint := s.notController()
		return &pb.GetMetadataResponse{Error: e, LeaderHint: hint}, nil
	}
	v, brokers, topics, parts := s.c.fsm.Metadata()
	return &pb.GetMetadataResponse{MetadataVersion: v, Brokers: brokers, Topics: topics, Partitions: parts}, nil
}

func (s *service) CreateTopic(ctx context.Context, req *pb.CreateTopicRequest) (*pb.CreateTopicResponse, error) {
	t := &TopicRec{Name: req.Name, NumPartitions: req.NumPartitions, ReplicationFactor: req.ReplicationFactor}
	if req.Config != nil {
		t.MinISR = req.Config.MinInsyncReplicas
		t.RetentionMs = req.Config.RetentionMs
		t.RetentionBytes = req.Config.RetentionBytes
	}
	if t.MinISR == 0 {
		// Default: 2 when replicated, otherwise 1.
		t.MinISR = 1
		if t.ReplicationFactor >= 2 {
			t.MinISR = 2
		}
	}
	res, err := s.c.propose(ctx, &Command{Type: CmdCreateTopic, CreateTopic: t})
	if e, hint := s.errorOf(res, err); e != nil {
		return &pb.CreateTopicResponse{Error: e, LeaderHint: hint}, nil
	}
	resp := &pb.CreateTopicResponse{}
	for _, p := range res.Partitions {
		resp.Partitions = append(resp.Partitions, partitionToProto(p))
	}
	s.c.log.Info("topic created", "topic", t.Name, "partitions", t.NumPartitions, "replication_factor", t.ReplicationFactor)
	return resp, nil
}

func (s *service) AlterPartition(ctx context.Context, req *pb.AlterPartitionRequest) (*pb.AlterPartitionResponse, error) {
	res, err := s.c.propose(ctx, &Command{Type: CmdAlterPartition, AlterPartition: &AlterPartitionCmd{
		Topic: req.Topic, Partition: req.Partition, BrokerID: req.BrokerId,
		LeaderEpoch: req.LeaderEpoch, PartitionEpoch: req.PartitionEpoch, NewISR: req.NewIsr}})
	resp := &pb.AlterPartitionResponse{}
	resp.Error, resp.LeaderHint = s.errorOf(res, err)
	if res != nil && len(res.Partitions) > 0 {
		resp.Partition = partitionToProto(res.Partitions[0])
	}
	return resp, nil
}

func (s *service) ControllerStatus(_ context.Context, _ *pb.ControllerStatusRequest) (*pb.ControllerStatusResponse, error) {
	stats := s.c.raft.Stats()
	resp := &pb.ControllerStatusResponse{
		NodeId:          s.c.cfg.NodeID,
		RaftState:       s.c.raft.State().String(),
		LeaderAddr:      s.c.LeaderGRPCAddr(),
		MetadataVersion: s.c.fsm.Version(),
	}
	if v, ok := parseUint(stats["term"]); ok {
		resp.Term = v
	}
	if v, ok := parseUint(stats["commit_index"]); ok {
		resp.CommitIndex = v
	}
	return resp, nil
}

func parseUint(s string) (uint64, bool) {
	var v uint64
	for _, ch := range s {
		if ch < '0' || ch > '9' {
			return 0, false
		}
		v = v*10 + uint64(ch-'0')
	}
	return v, s != ""
}

func (s *service) CommitRemoteSegment(ctx context.Context, req *pb.CommitRemoteSegmentRequest) (*pb.CommitRemoteSegmentResponse, error) {
	seg := req.Segment
	if seg == nil {
		return &pb.CommitRemoteSegmentResponse{Error: &pb.Error{Code: pb.ErrorCode_INVALID_REQUEST, Message: "missing segment"}}, nil
	}
	rec := RemoteSegRec{Base: seg.BaseOffset, End: seg.EndOffset, Key: seg.ObjectKey, Size: seg.SizeBytes,
		CRC: seg.Crc, MaxTimestamp: seg.MaxTimestampMs}
	for _, e := range seg.Epochs {
		rec.Epochs = append(rec.Epochs, EpochRec{Epoch: e.Epoch, Start: e.StartOffset})
	}
	res, err := s.c.propose(ctx, &Command{Type: CmdCommitRemoteSegment, CommitRemote: &CommitRemoteCmd{
		Topic: req.Topic, Partition: req.Partition, BrokerID: req.BrokerId, LeaderEpoch: req.LeaderEpoch, Segment: rec}})
	resp := &pb.CommitRemoteSegmentResponse{}
	resp.Error, resp.LeaderHint = s.errorOf(res, err)
	if p, ok := s.c.fsm.Partition(req.Topic, req.Partition); ok {
		resp.RemoteEndOffset = p.remoteEnd()
	}
	if resp.Error == nil {
		s.c.m.RemoteSegmentsCommitted.Inc()
	}
	return resp, nil
}

func (s *service) ListRemoteSegments(_ context.Context, req *pb.ListRemoteSegmentsRequest) (*pb.ListRemoteSegmentsResponse, error) {
	if !s.c.IsLeader() {
		e, hint := s.notController()
		return &pb.ListRemoteSegmentsResponse{Error: e, LeaderHint: hint}, nil
	}
	segs, ok := s.c.fsm.RemoteSegments(req.Topic, req.Partition)
	if !ok {
		return &pb.ListRemoteSegmentsResponse{Error: &pb.Error{Code: pb.ErrorCode_UNKNOWN_TOPIC_OR_PARTITION}}, nil
	}
	return &pb.ListRemoteSegmentsResponse{Segments: segs}, nil
}

func (s *service) JoinGroup(ctx context.Context, req *pb.JoinGroupRequest) (*pb.JoinGroupResponse, error) {
	if !s.c.IsLeader() {
		e, hint := s.notController()
		return &pb.JoinGroupResponse{Error: e, LeaderHint: hint}, nil
	}
	if req.Group == "" || len(req.Topics) == 0 {
		return &pb.JoinGroupResponse{Error: &pb.Error{Code: pb.ErrorCode_INVALID_REQUEST, Message: "group and topics are required"}}, nil
	}
	resp, err := s.c.groups.join(ctx, req)
	if err != nil {
		if errors.Is(err, errNotLeaderAnymore) || errors.Is(err, errNotController) {
			e, hint := s.notController()
			return &pb.JoinGroupResponse{Error: e, LeaderHint: hint}, nil
		}
		return &pb.JoinGroupResponse{Error: &pb.Error{Code: pb.ErrorCode_INTERNAL, Message: err.Error()}}, nil
	}
	return resp, nil
}

func (s *service) GroupHeartbeat(_ context.Context, req *pb.GroupHeartbeatRequest) (*pb.GroupHeartbeatResponse, error) {
	if !s.c.IsLeader() {
		e, hint := s.notController()
		return &pb.GroupHeartbeatResponse{Error: e, LeaderHint: hint}, nil
	}
	return &pb.GroupHeartbeatResponse{Error: s.c.groups.heartbeat(req)}, nil
}

func (s *service) LeaveGroup(_ context.Context, req *pb.LeaveGroupRequest) (*pb.LeaveGroupResponse, error) {
	if !s.c.IsLeader() {
		e, hint := s.notController()
		return &pb.LeaveGroupResponse{Error: e, LeaderHint: hint}, nil
	}
	s.c.groups.leave(req)
	return &pb.LeaveGroupResponse{}, nil
}

func (s *service) CommitOffsets(ctx context.Context, req *pb.CommitOffsetsRequest) (*pb.CommitOffsetsResponse, error) {
	if !s.c.IsLeader() {
		e, hint := s.notController()
		return &pb.CommitOffsetsResponse{Error: e, LeaderHint: hint}, nil
	}
	if e := s.c.groups.checkGeneration(req.Group, req.MemberId, req.Generation); e != nil {
		return &pb.CommitOffsetsResponse{Error: e}, nil
	}
	offs := map[string]int64{}
	for _, o := range req.Offsets {
		offs[partKey(o.Topic, o.Partition)] = o.Offset
	}
	res, err := s.c.propose(ctx, &Command{Type: CmdCommitGroup, CommitGroup: &CommitGroupCmd{
		Group: req.Group, Generation: req.Generation, Offsets: offs}})
	resp := &pb.CommitOffsetsResponse{}
	resp.Error, resp.LeaderHint = s.errorOf(res, err)
	return resp, nil
}

func (s *service) FetchOffsets(_ context.Context, req *pb.FetchOffsetsRequest) (*pb.FetchOffsetsResponse, error) {
	if !s.c.IsLeader() {
		e, hint := s.notController()
		return &pb.FetchOffsetsResponse{Error: e, LeaderHint: hint}, nil
	}
	_, all := s.c.fsm.GroupInfo(req.Group)
	if len(req.Partitions) == 0 {
		return &pb.FetchOffsetsResponse{Offsets: all}, nil
	}
	want := map[string]bool{}
	for _, tp := range req.Partitions {
		want[partKey(tp.Topic, tp.Partition)] = true
	}
	resp := &pb.FetchOffsetsResponse{}
	for _, o := range all {
		if want[partKey(o.Topic, o.Partition)] {
			resp.Offsets = append(resp.Offsets, o)
		}
	}
	return resp, nil
}

func (s *service) DescribeGroup(_ context.Context, req *pb.DescribeGroupRequest) (*pb.DescribeGroupResponse, error) {
	if !s.c.IsLeader() {
		e, hint := s.notController()
		return &pb.DescribeGroupResponse{Error: e, LeaderHint: hint}, nil
	}
	gen, offs := s.c.fsm.GroupInfo(req.Group)
	return &pb.DescribeGroupResponse{Generation: gen, Members: s.c.groups.describe(req.Group), Committed: offs}, nil
}
