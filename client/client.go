// Package client holds pieces shared by the TierLog producer and consumer
// libraries: protocol errors, a gRPC connection pool and a metadata cache.
package client

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sort"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	pb "tierlog/gen/tierlog/v1"
)

// Error is a protocol error returned by a broker or controller.
type Error struct {
	Code    pb.ErrorCode
	Message string
}

func (e *Error) Error() string {
	if e.Message == "" {
		return e.Code.String()
	}
	return fmt.Sprintf("%s: %s", e.Code, e.Message)
}

// FromProto converts a response error (nil if none).
func FromProto(e *pb.Error) error {
	if e == nil || e.Code == pb.ErrorCode_NONE {
		return nil
	}
	return &Error{Code: e.Code, Message: e.Message}
}

// CodeOf returns the protocol error code of err (NONE if not a protocol error).
func CodeOf(err error) pb.ErrorCode {
	var e *Error
	if errors.As(err, &e) {
		return e.Code
	}
	return pb.ErrorCode_NONE
}

// NeedsMetadataRefresh reports whether err means the client's view of
// leadership is stale.
func NeedsMetadataRefresh(err error) bool {
	switch CodeOf(err) {
	case pb.ErrorCode_NOT_LEADER, pb.ErrorCode_FENCED_LEADER_EPOCH, pb.ErrorCode_UNKNOWN_LEADER_EPOCH,
		pb.ErrorCode_UNKNOWN_TOPIC_OR_PARTITION, pb.ErrorCode_BROKER_NOT_AVAILABLE, pb.ErrorCode_OFFLINE_PARTITION:
		return true
	}
	return false
}

// IsTransient reports whether err is a transport-level failure (broker down,
// unreachable, timed out) that is worth retrying after a metadata refresh, or
// a retriable protocol error.
func IsTransient(err error) bool {
	if err == nil {
		return false
	}
	switch CodeOf(err) {
	case pb.ErrorCode_REQUEST_TIMED_OUT, pb.ErrorCode_NOT_ENOUGH_REPLICAS, pb.ErrorCode_NOT_ENOUGH_REPLICAS_AFTER_APPEND:
		return true
	case pb.ErrorCode_NONE:
	default:
		return false
	}
	switch status.Code(err) {
	case codes.Unavailable, codes.DeadlineExceeded, codes.Aborted, codes.ResourceExhausted:
		return true
	}
	return false
}

// Pool caches one gRPC connection per address.
type Pool struct {
	mu    sync.Mutex
	conns map[string]*grpc.ClientConn
}

// NewPool returns an empty pool.
func NewPool() *Pool { return &Pool{conns: map[string]*grpc.ClientConn{}} }

// Get returns a (lazily connecting) connection to addr.
func (p *Pool) Get(addr string) (*grpc.ClientConn, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if c, ok := p.conns[addr]; ok {
		return c, nil
	}
	c, err := grpc.NewClient(addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(32<<20), grpc.MaxCallSendMsgSize(32<<20)))
	if err != nil {
		return nil, err
	}
	p.conns[addr] = c
	return c, nil
}

// Broker returns a BrokerService client for addr.
func (p *Pool) Broker(addr string) (pb.BrokerServiceClient, error) {
	c, err := p.Get(addr)
	if err != nil {
		return nil, err
	}
	return pb.NewBrokerServiceClient(c), nil
}

// Close closes every connection.
func (p *Pool) Close() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for a, c := range p.conns {
		_ = c.Close()
		delete(p.conns, a)
	}
}

// Metadata is a client-side cache of cluster metadata, refreshed from any
// reachable broker.
type Metadata struct {
	pool      *Pool
	bootstrap []string

	mu         sync.RWMutex
	brokers    map[int32]*pb.BrokerInfo
	partitions map[string][]*pb.PartitionState // topic -> partitions sorted by id
	topics     map[string]*pb.TopicInfo
	version    uint64
	refreshed  time.Time
}

// NewMetadata creates a cache that bootstraps from the given broker addresses.
func NewMetadata(pool *Pool, bootstrap []string) *Metadata {
	return &Metadata{pool: pool, bootstrap: bootstrap,
		brokers: map[int32]*pb.BrokerInfo{}, partitions: map[string][]*pb.PartitionState{}, topics: map[string]*pb.TopicInfo{}}
}

// Refresh fetches metadata from a known broker (trying bootstrap addresses
// and known brokers in random order).
func (m *Metadata) Refresh(ctx context.Context) error {
	addrs := m.candidateAddrs()
	var lastErr error
	for _, addr := range addrs {
		bc, err := m.pool.Broker(addr)
		if err != nil {
			lastErr = err
			continue
		}
		cctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		resp, err := bc.Metadata(cctx, &pb.MetadataRequest{})
		cancel()
		if err != nil {
			lastErr = err
			continue
		}
		m.install(resp)
		return nil
	}
	if lastErr == nil {
		lastErr = errors.New("no bootstrap brokers configured")
	}
	return fmt.Errorf("metadata refresh failed: %w", lastErr)
}

func (m *Metadata) candidateAddrs() []string {
	m.mu.RLock()
	seen := map[string]bool{}
	var addrs []string
	for _, b := range m.brokers {
		if !b.Fenced && !seen[b.Addr] {
			seen[b.Addr] = true
			addrs = append(addrs, b.Addr)
		}
	}
	m.mu.RUnlock()
	rand.Shuffle(len(addrs), func(i, j int) { addrs[i], addrs[j] = addrs[j], addrs[i] })
	boot := append([]string(nil), m.bootstrap...)
	rand.Shuffle(len(boot), func(i, j int) { boot[i], boot[j] = boot[j], boot[i] })
	for _, a := range boot {
		if !seen[a] {
			addrs = append(addrs, a)
		}
	}
	return addrs
}

func (m *Metadata) install(resp *pb.MetadataResponse) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if resp.MetadataVersion < m.version {
		return // older view from a lagging broker
	}
	m.version = resp.MetadataVersion
	m.brokers = map[int32]*pb.BrokerInfo{}
	for _, b := range resp.Brokers {
		m.brokers[b.Id] = b
	}
	m.topics = map[string]*pb.TopicInfo{}
	for _, t := range resp.Topics {
		m.topics[t.Name] = t
	}
	m.partitions = map[string][]*pb.PartitionState{}
	for _, p := range resp.Partitions {
		m.partitions[p.Topic] = append(m.partitions[p.Topic], p)
	}
	for _, ps := range m.partitions {
		sort.Slice(ps, func(i, j int) bool { return ps[i].Partition < ps[j].Partition })
	}
	m.refreshed = time.Now()
}

// Partitions returns the partitions of topic (nil if unknown).
func (m *Metadata) Partitions(topic string) []*pb.PartitionState {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.partitions[topic]
}

// Topics returns known topics.
func (m *Metadata) Topics() []*pb.TopicInfo {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]*pb.TopicInfo, 0, len(m.topics))
	for _, t := range m.topics {
		out = append(out, t)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// Brokers returns known brokers sorted by id.
func (m *Metadata) Brokers() []*pb.BrokerInfo {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]*pb.BrokerInfo, 0, len(m.brokers))
	for _, b := range m.brokers {
		out = append(out, b)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Id < out[j].Id })
	return out
}

// Leader returns the leader address and epoch of a partition.
func (m *Metadata) Leader(topic string, partition int32) (addr string, epoch int32, err error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	ps := m.partitions[topic]
	if int(partition) >= len(ps) || partition < 0 || ps[partition].Partition != partition {
		return "", 0, &Error{Code: pb.ErrorCode_UNKNOWN_TOPIC_OR_PARTITION, Message: fmt.Sprintf("%s-%d", topic, partition)}
	}
	st := ps[partition]
	if st.Leader < 0 {
		return "", 0, &Error{Code: pb.ErrorCode_OFFLINE_PARTITION, Message: fmt.Sprintf("%s-%d has no leader", topic, partition)}
	}
	b, ok := m.brokers[st.Leader]
	if !ok {
		return "", 0, &Error{Code: pb.ErrorCode_BROKER_NOT_AVAILABLE, Message: fmt.Sprintf("leader %d unknown", st.Leader)}
	}
	return b.Addr, st.LeaderEpoch, nil
}

// EnsureTopic refreshes metadata if topic is unknown and returns its partition count.
func (m *Metadata) EnsureTopic(ctx context.Context, topic string) (int, error) {
	if n := len(m.Partitions(topic)); n > 0 {
		return n, nil
	}
	if err := m.Refresh(ctx); err != nil {
		return 0, err
	}
	if n := len(m.Partitions(topic)); n > 0 {
		return n, nil
	}
	return 0, &Error{Code: pb.ErrorCode_UNKNOWN_TOPIC_OR_PARTITION, Message: topic}
}
