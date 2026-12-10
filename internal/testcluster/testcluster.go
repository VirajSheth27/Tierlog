// Package testcluster starts an in-process TierLog cluster (controllers and
// brokers on localhost ports) for integration tests, with helpers to kill,
// restart and inspect nodes.
package testcluster

import (
	"context"
	"fmt"
	"io"
	"math/rand"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"tierlog/client"
	pb "tierlog/gen/tierlog/v1"
	"tierlog/internal/broker"
	"tierlog/internal/config"
	"tierlog/internal/controller"
	"tierlog/internal/failpoint"
	"tierlog/internal/logging"
	"tierlog/internal/metrics"
	"tierlog/internal/objstore"
)

// Options configures a test cluster. Zero values get test-friendly defaults.
type Options struct {
	Controllers       int
	Brokers           int
	SessionTimeout    time.Duration
	HeartbeatInterval time.Duration
	ReplicaLagTimeMax time.Duration
	SegmentBytes      int64
	LocalRetention    time.Duration
	// ExtraBrokerArgs / ExtraControllerArgs are appended to each node's flags.
	ExtraBrokerArgs     []string
	ExtraControllerArgs []string
	// Verbose sends node logs to stderr (otherwise discarded).
	Verbose bool
	// Store is shared by all nodes (default: a fresh in-memory store).
	Store objstore.Store
	// NoTiering disables tiered storage entirely.
	NoTiering bool
}

func (o *Options) defaults() {
	if o.Controllers == 0 {
		o.Controllers = 3
	}
	if o.Brokers == 0 {
		o.Brokers = 3
	}
	if o.SessionTimeout == 0 {
		o.SessionTimeout = 3 * time.Second
	}
	if o.HeartbeatInterval == 0 {
		o.HeartbeatInterval = 200 * time.Millisecond
	}
	if o.ReplicaLagTimeMax == 0 {
		o.ReplicaLagTimeMax = 2 * time.Second
	}
	if o.SegmentBytes == 0 {
		o.SegmentBytes = 4096
	}
	if o.LocalRetention == 0 {
		o.LocalRetention = time.Hour
	}
	if o.Store == nil && !o.NoTiering {
		o.Store = objstore.NewMemory()
	}
}

// ControllerNode is one controller and how to restart it.
type ControllerNode struct {
	Cfg        *config.Controller
	C          *controller.Controller // nil while stopped
	Metrics    *metrics.Controller
	Failpoints *failpoint.Registry
}

// BrokerNode is one broker and how to restart it.
type BrokerNode struct {
	Cfg        *config.Broker
	b          atomic.Pointer[broker.Broker] // nil while stopped
	Metrics    *metrics.Broker
	Failpoints *failpoint.Registry
}

// Broker returns the broker currently running on this node, or nil while
// stopped. Safe to call concurrently with StartBroker/StopBroker/KillBroker,
// including from a test's WaitFor polling closure while another goroutine
// (e.g. a crash failpoint's OnCrash) kills the broker.
func (n *BrokerNode) Broker() *broker.Broker { return n.b.Load() }

// Cluster is a running in-process cluster.
type Cluster struct {
	t           testing.TB
	opts        Options
	Dir         string
	Controllers []*ControllerNode
	Brokers     []*BrokerNode
	pool        *client.Pool
	ctrl        *client.ControllerClient
}

var (
	portMu   sync.Mutex
	portRand = rand.New(rand.NewSource(time.Now().UnixNano() ^ int64(os.Getpid())))
	usedPort = map[int]bool{}
)

// FreePort returns a localhost port that was free a moment ago. Ports are
// drawn from 20000-32767, below the OS ephemeral range (Linux 32768+,
// Windows 49152+), so listeners on ":0" in other test processes can never be
// handed a port this cluster is about to bind.
func FreePort(t testing.TB) int {
	t.Helper()
	portMu.Lock()
	defer portMu.Unlock()
	for attempt := 0; attempt < 1000; attempt++ {
		port := 20000 + portRand.Intn(12768)
		if usedPort[port] {
			continue
		}
		l, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", port))
		if err != nil {
			continue
		}
		l.Close()
		usedPort[port] = true
		return port
	}
	t.Fatal("no free port found")
	return 0
}

// New starts a cluster and waits until a controller leader exists and every
// broker has registered. The cluster is closed automatically at test end.
func New(t testing.TB, opts Options) *Cluster {
	t.Helper()
	opts.defaults()
	c := &Cluster{t: t, opts: opts, Dir: t.TempDir(), pool: client.NewPool()}

	var peers []string
	type ports struct{ grpc, raft, admin int }
	cports := make([]ports, opts.Controllers)
	for i := range cports {
		cports[i] = ports{FreePort(t), FreePort(t), FreePort(t)}
		peers = append(peers, fmt.Sprintf("c%d=127.0.0.1:%d=127.0.0.1:%d", i+1, cports[i].raft, cports[i].grpc))
	}
	var ctrlAddrs []string
	for i, p := range cports {
		args := []string{
			"--node-id", fmt.Sprintf("c%d", i+1),
			"--listen-addr", fmt.Sprintf("127.0.0.1:%d", p.grpc),
			"--raft-addr", fmt.Sprintf("127.0.0.1:%d", p.raft),
			"--admin-addr", fmt.Sprintf("127.0.0.1:%d", p.admin),
			"--data-dir", filepath.Join(c.Dir, fmt.Sprintf("controller-%d", i+1)),
			"--peers", joinComma(peers),
			"--session-timeout", opts.SessionTimeout.String(),
			"--heartbeat-interval", opts.HeartbeatInterval.String(),
			"--raft-heartbeat-timeout", "500ms",
			"--raft-election-timeout", "500ms",
		}
		args = append(args, opts.ExtraControllerArgs...)
		cfg, err := config.ParseController(args)
		if err != nil {
			t.Fatal(err)
		}
		c.Controllers = append(c.Controllers, &ControllerNode{Cfg: cfg})
		ctrlAddrs = append(ctrlAddrs, cfg.ListenAddr)
	}
	c.ctrl = client.NewControllerClient(c.pool, ctrlAddrs)
	t.Cleanup(c.Close)
	for i := range c.Controllers {
		c.StartController(i)
	}
	c.WaitForControllerLeader(15 * time.Second)

	for i := 0; i < opts.Brokers; i++ {
		args := []string{
			"--id", strconv.Itoa(i + 1),
			"--listen-addr", fmt.Sprintf("127.0.0.1:%d", FreePort(t)),
			"--admin-addr", fmt.Sprintf("127.0.0.1:%d", FreePort(t)),
			"--data-dir", filepath.Join(c.Dir, fmt.Sprintf("broker-%d", i+1)),
			"--controllers", joinComma(ctrlAddrs),
			"--session-timeout", opts.SessionTimeout.String(),
			"--heartbeat-interval", opts.HeartbeatInterval.String(),
			"--replica-lag-time-max", opts.ReplicaLagTimeMax.String(),
			"--segment-bytes", strconv.FormatInt(opts.SegmentBytes, 10),
			"--local-retention", opts.LocalRetention.String(),
			"--flush-interval", "100ms",
			"--tier-check-interval", "200ms",
		}
		args = append(args, opts.ExtraBrokerArgs...)
		cfg, err := config.ParseBroker(args)
		if err != nil {
			t.Fatal(err)
		}
		c.Brokers = append(c.Brokers, &BrokerNode{Cfg: cfg})
		c.StartBroker(i)
	}
	c.WaitFor(15*time.Second, "all brokers registered", func() bool {
		return c.liveBrokerCount() == opts.Brokers
	})
	return c
}

func joinComma(v []string) string {
	out := ""
	for i, s := range v {
		if i > 0 {
			out += ","
		}
		out += s
	}
	return out
}

func (c *Cluster) logWriter() io.Writer {
	if c.opts.Verbose {
		return os.Stderr
	}
	return io.Discard
}

// StartController (re)starts controller i from its data directory.
func (c *Cluster) StartController(i int) {
	c.t.Helper()
	n := c.Controllers[i]
	w := c.logWriter()
	n.Metrics = metrics.NewController(metrics.NewRegistry())
	n.Failpoints = failpoint.New()
	ctrl, err := controller.New(controller.Options{
		Config:        n.Cfg,
		Logger:        logging.New(w, "debug", "role", "controller", "node_id", n.Cfg.NodeID),
		Metrics:       n.Metrics,
		Failpoints:    n.Failpoints,
		RaftLogOutput: w,
		Store:         c.opts.Store,
	})
	if err != nil {
		c.t.Fatalf("start controller %d: %v", i, err)
	}
	n.C = ctrl
}

// StopController stops controller i (its data is kept).
func (c *Cluster) StopController(i int) {
	if n := c.Controllers[i]; n.C != nil {
		n.C.Stop()
		n.C = nil
	}
}

// StartBroker (re)starts broker i with the same id, address and data directory.
func (c *Cluster) StartBroker(i int) {
	c.t.Helper()
	n := c.Brokers[i]
	w := c.logWriter()
	n.Metrics = metrics.NewBroker(metrics.NewRegistry())
	n.Failpoints = failpoint.New()
	idx := i
	n.Failpoints.OnCrash = func(string) { go c.KillBroker(idx) }
	b, err := broker.New(n.Cfg, broker.Deps{
		Logger:     logging.New(w, "debug", "role", "broker", "node_id", n.Cfg.ID),
		Metrics:    n.Metrics,
		Failpoints: n.Failpoints,
		Store:      c.opts.Store,
	})
	if err != nil {
		c.t.Fatalf("broker %d: %v", i, err)
	}
	var startErr error
	for attempt := 0; attempt < 50; attempt++ { // the port may linger briefly after a kill
		if startErr = b.Start(); startErr == nil {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if startErr != nil {
		c.t.Fatalf("start broker %d: %v", i, startErr)
	}
	n.b.Store(b)
}

// StopBroker stops broker i gracefully.
func (c *Cluster) StopBroker(i int) {
	n := c.Brokers[i]
	if b := n.b.Load(); b != nil {
		b.Stop()
		n.b.Store(nil)
	}
}

// KillBroker stops broker i abruptly without flushing (crash simulation).
func (c *Cluster) KillBroker(i int) {
	n := c.Brokers[i]
	if b := n.b.Load(); b != nil {
		b.Kill()
		n.b.Store(nil)
	}
}

// WipeBroker deletes broker i's data directory (it must be stopped).
func (c *Cluster) WipeBroker(i int) {
	c.t.Helper()
	if err := os.RemoveAll(c.Brokers[i].Cfg.DataDir); err != nil {
		c.t.Fatal(err)
	}
}

// BrokerByID returns the node with the given broker id.
func (c *Cluster) BrokerByID(id int32) *BrokerNode {
	for _, n := range c.Brokers {
		if int32(n.Cfg.ID) == id {
			return n
		}
	}
	return nil
}

// BrokerIndex returns the index of broker id.
func (c *Cluster) BrokerIndex(id int32) int {
	for i, n := range c.Brokers {
		if int32(n.Cfg.ID) == id {
			return i
		}
	}
	return -1
}

// Bootstrap returns the addresses of running brokers.
func (c *Cluster) Bootstrap() []string {
	var out []string
	for _, n := range c.Brokers {
		out = append(out, n.Cfg.ListenAddr)
	}
	return out
}

// ControllerAddrs returns every controller's gRPC address.
func (c *Cluster) ControllerAddrs() []string {
	var out []string
	for _, n := range c.Controllers {
		out = append(out, n.Cfg.ListenAddr)
	}
	return out
}

// ControllerClient returns a client for the controller quorum.
func (c *Cluster) ControllerClient() *client.ControllerClient { return c.ctrl }

// Pool returns the cluster's shared connection pool.
func (c *Cluster) Pool() *client.Pool { return c.pool }

// LeaderController returns the index of the ready controller leader, or -1.
func (c *Cluster) LeaderController() int {
	for i, n := range c.Controllers {
		if n.C != nil && n.C.IsLeader() {
			return i
		}
	}
	return -1
}

// WaitForControllerLeader waits until some controller is a ready leader.
func (c *Cluster) WaitForControllerLeader(timeout time.Duration) int {
	c.t.Helper()
	c.WaitFor(timeout, "controller leader", func() bool { return c.LeaderController() >= 0 })
	return c.LeaderController()
}

// WaitFor polls cond every 20ms until it is true or timeout passes.
func (c *Cluster) WaitFor(timeout time.Duration, what string, cond func() bool) {
	c.t.Helper()
	deadline := time.Now().Add(timeout)
	for !cond() {
		if time.Now().After(deadline) {
			c.t.Fatalf("timed out after %s waiting for: %s", timeout, what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func (c *Cluster) liveBrokerCount() int {
	i := c.LeaderController()
	if i < 0 {
		return 0
	}
	alive, _ := c.Controllers[i].C.FSM().Counts()
	return alive
}

// Metadata returns the controller leader's metadata.
func (c *Cluster) Metadata(ctx context.Context) *pb.GetMetadataResponse {
	c.t.Helper()
	var resp *pb.GetMetadataResponse
	err := c.ctrl.Call(ctx, func(ctx context.Context, cl pb.ControllerServiceClient) (*pb.Error, string, error) {
		r, err := cl.GetMetadata(ctx, &pb.GetMetadataRequest{})
		if err != nil {
			return nil, "", err
		}
		resp = r
		return r.Error, r.LeaderHint, nil
	})
	if err != nil {
		c.t.Fatalf("metadata: %v", err)
	}
	return resp
}

// Partition returns the controller's state for one partition.
func (c *Cluster) Partition(ctx context.Context, topic string, partition int32) *pb.PartitionState {
	c.t.Helper()
	for _, p := range c.Metadata(ctx).Partitions {
		if p.Topic == topic && p.Partition == partition {
			return p
		}
	}
	c.t.Fatalf("partition %s-%d not found", topic, partition)
	return nil
}

// CreateTopic creates a topic and waits until every assigned broker has
// applied the metadata (leaders are ready to accept writes).
func (c *Cluster) CreateTopic(ctx context.Context, name string, partitions, rf, minISR int) []*pb.PartitionState {
	c.t.Helper()
	var resp *pb.CreateTopicResponse
	err := c.ctrl.Call(ctx, func(ctx context.Context, cl pb.ControllerServiceClient) (*pb.Error, string, error) {
		r, err := cl.CreateTopic(ctx, &pb.CreateTopicRequest{Name: name, NumPartitions: int32(partitions),
			ReplicationFactor: int32(rf), Config: &pb.TopicConfig{MinInsyncReplicas: int32(minISR)}})
		if err != nil {
			return nil, "", err
		}
		resp = r
		return r.Error, r.LeaderHint, nil
	})
	if err != nil {
		c.t.Fatalf("create topic %s: %v", name, err)
	}
	c.WaitFor(10*time.Second, "brokers applied topic "+name, func() bool {
		for _, p := range resp.Partitions {
			for _, id := range p.Replicas {
				n := c.BrokerByID(id)
				if n == nil {
					continue
				}
				b := n.Broker()
				if b == nil {
					continue
				}
				if b.Partition(broker.TP{Topic: name, Partition: p.Partition}) == nil {
					return false
				}
			}
		}
		return true
	})
	return resp.Partitions
}

// Close stops every node.
func (c *Cluster) Close() {
	for i := range c.Brokers {
		c.StopBroker(i)
	}
	for i := range c.Controllers {
		c.StopController(i)
	}
	c.pool.Close()
}

// Store returns the object store shared by the cluster (nil if tiering is off).
func (c *Cluster) Store() objstore.Store { return c.opts.Store }

// CreateTopicWithConfig creates a topic with explicit retention settings.
func (c *Cluster) CreateTopicWithConfig(ctx context.Context, name string, partitions, rf int, cfg *pb.TopicConfig) []*pb.PartitionState {
	c.t.Helper()
	var resp *pb.CreateTopicResponse
	err := c.ctrl.Call(ctx, func(ctx context.Context, cl pb.ControllerServiceClient) (*pb.Error, string, error) {
		r, err := cl.CreateTopic(ctx, &pb.CreateTopicRequest{Name: name, NumPartitions: int32(partitions),
			ReplicationFactor: int32(rf), Config: cfg})
		if err != nil {
			return nil, "", err
		}
		resp = r
		return r.Error, r.LeaderHint, nil
	})
	if err != nil {
		c.t.Fatalf("create topic %s: %v", name, err)
	}
	c.WaitFor(10*time.Second, "brokers applied topic "+name, func() bool {
		for _, p := range resp.Partitions {
			for _, id := range p.Replicas {
				n := c.BrokerByID(id)
				if n == nil {
					continue
				}
				if b := n.Broker(); b != nil && b.Partition(broker.TP{Topic: name, Partition: p.Partition}) == nil {
					return false
				}
			}
		}
		return true
	})
	return resp.Partitions
}

// RemoteSegments returns the controller leader's remote segment list.
func (c *Cluster) RemoteSegments(topic string, partition int32) []*pb.RemoteSegment {
	i := c.LeaderController()
	if i < 0 {
		return nil
	}
	segs, _ := c.Controllers[i].C.FSM().RemoteSegments(topic, partition)
	return segs
}
