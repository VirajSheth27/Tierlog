package broker

import (
	"fmt"
	"sort"

	pb "tierlog/gen/tierlog/v1"
	"tierlog/internal/config"
)

// TP identifies a topic partition.
type TP struct {
	Topic     string
	Partition int32
}

func (tp TP) String() string { return fmt.Sprintf("%s-%d", tp.Topic, tp.Partition) }

// Snapshot is an immutable view of cluster metadata as known by a broker.
type Snapshot struct {
	Version         uint64
	Brokers         map[int32]*pb.BrokerInfo
	Topics          map[string]*pb.TopicInfo
	Partitions      map[TP]*pb.PartitionState
	ControllerAddrs []string
	// ExternalControllerAddrs are controller addresses for clients outside the cluster network.
	ExternalControllerAddrs []string
}

// WithExternalControllers sets the external controller addresses and returns s.
func (s *Snapshot) WithExternalControllers(addrs []string) *Snapshot {
	s.ExternalControllerAddrs = addrs
	return s
}

// NewSnapshot builds a snapshot from lists (as received from the controller).
func NewSnapshot(version uint64, brokers []*pb.BrokerInfo, topics []*pb.TopicInfo, parts []*pb.PartitionState, controllers []string) *Snapshot {
	s := &Snapshot{
		Version:         version,
		Brokers:         make(map[int32]*pb.BrokerInfo, len(brokers)),
		Topics:          make(map[string]*pb.TopicInfo, len(topics)),
		Partitions:      make(map[TP]*pb.PartitionState, len(parts)),
		ControllerAddrs: controllers,
	}
	for _, b := range brokers {
		s.Brokers[b.Id] = b
	}
	for _, t := range topics {
		s.Topics[t.Name] = t
	}
	for _, p := range parts {
		s.Partitions[TP{p.Topic, p.Partition}] = p
	}
	return s
}

// StandaloneSnapshot describes a one-broker cluster in which the broker leads
// every partition of the given topics at epoch 0 with min ISR 1.
func StandaloneSnapshot(self *pb.BrokerInfo, topics []config.TopicSpec) *Snapshot {
	var tinfos []*pb.TopicInfo
	var parts []*pb.PartitionState
	for _, t := range topics {
		tinfos = append(tinfos, &pb.TopicInfo{
			Name: t.Name, NumPartitions: t.Partitions, ReplicationFactor: 1,
			Config: &pb.TopicConfig{MinInsyncReplicas: 1},
		})
		for p := int32(0); p < t.Partitions; p++ {
			parts = append(parts, &pb.PartitionState{
				Topic: t.Name, Partition: p, Replicas: []int32{self.Id}, Leader: self.Id,
				Isr: []int32{self.Id}, RemoteLogStartOffset: -1, RemoteEndOffset: -1,
			})
		}
	}
	return NewSnapshot(1, []*pb.BrokerInfo{self}, tinfos, parts, nil)
}

// ToMetadataResponse renders the snapshot, filtered to topics (all if empty).
func (s *Snapshot) ToMetadataResponse(topics []string) *pb.MetadataResponse {
	want := map[string]bool{}
	for _, t := range topics {
		want[t] = true
	}
	resp := &pb.MetadataResponse{MetadataVersion: s.Version, ControllerAddrs: s.ControllerAddrs, ExternalControllerAddrs: s.ExternalControllerAddrs}
	for _, b := range s.Brokers {
		resp.Brokers = append(resp.Brokers, b)
	}
	sort.Slice(resp.Brokers, func(i, j int) bool { return resp.Brokers[i].Id < resp.Brokers[j].Id })
	for name, t := range s.Topics {
		if len(want) == 0 || want[name] {
			resp.Topics = append(resp.Topics, t)
		}
	}
	sort.Slice(resp.Topics, func(i, j int) bool { return resp.Topics[i].Name < resp.Topics[j].Name })
	for tp, p := range s.Partitions {
		if len(want) == 0 || want[tp.Topic] {
			resp.Partitions = append(resp.Partitions, p)
		}
	}
	sort.Slice(resp.Partitions, func(i, j int) bool {
		a, b := resp.Partitions[i], resp.Partitions[j]
		if a.Topic != b.Topic {
			return a.Topic < b.Topic
		}
		return a.Partition < b.Partition
	})
	return resp
}

// MinISR returns the topic's min.insync.replicas, or def when unset.
func (s *Snapshot) MinISR(topic string, def int) int {
	if t, ok := s.Topics[topic]; ok && t.Config != nil && t.Config.MinInsyncReplicas > 0 {
		return int(t.Config.MinInsyncReplicas)
	}
	return def
}

func contains(ids []int32, id int32) bool {
	for _, x := range ids {
		if x == id {
			return true
		}
	}
	return false
}
