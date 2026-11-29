package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hashicorp/go-hclog"
	"github.com/hashicorp/raft"
	raftboltdb "github.com/hashicorp/raft-boltdb/v2"
	"google.golang.org/grpc"

	pb "tierlog/gen/tierlog/v1"
	"tierlog/internal/config"
	"tierlog/internal/failpoint"
	"tierlog/internal/metrics"
)

// Options configures a controller node.
type Options struct {
	Config     *config.Controller
	Logger     *slog.Logger
	Metrics    *metrics.Controller
	Failpoints *failpoint.Registry
	// RaftLogOutput receives hashicorp/raft's own JSON logs (stderr when nil,
	// io.Discard to silence).
	RaftLogOutput io.Writer
}

// Controller is one node of the controller quorum.
type Controller struct {
	cfg   *config.Controller
	log   *slog.Logger
	m     *metrics.Controller
	fp    *failpoint.Registry
	peers map[string]config.Peer

	fsm       *FSM
	raft      *raft.Raft
	transport *raft.NetworkTransport
	store     *raftboltdb.BoltStore

	grpcSrv *grpc.Server
	lis     net.Listener

	// ready is true once this node is leader and has applied every entry
	// committed by previous leaders (Barrier), so reads are up to date.
	ready atomic.Bool

	hbMu          sync.Mutex
	lastHeartbeat map[int32]time.Time

	stopCh  chan struct{}
	wg      sync.WaitGroup
	stopped atomic.Bool
}

// New creates the Raft node, recovering state from disk or bootstrapping the
// static peer set on first start, and starts serving gRPC.
func New(opts Options) (*Controller, error) {
	cfg := opts.Config
	if opts.Logger == nil {
		opts.Logger = slog.New(slog.DiscardHandler)
	}
	if opts.Metrics == nil {
		opts.Metrics = metrics.NewController(metrics.NewRegistry())
	}
	if opts.RaftLogOutput == nil {
		opts.RaftLogOutput = os.Stderr
	}
	peerList, err := config.ParsePeers(cfg.Peers)
	if err != nil {
		return nil, err
	}
	c := &Controller{
		cfg: cfg, log: opts.Logger, m: opts.Metrics, fp: opts.Failpoints,
		peers: map[string]config.Peer{}, fsm: NewFSM(),
		lastHeartbeat: map[int32]time.Time{}, stopCh: make(chan struct{}),
	}
	for _, p := range peerList {
		c.peers[p.ID] = p
	}
	c.fsm.onApply = c.updateStateGauges

	if err := os.MkdirAll(cfg.DataDir, 0o755); err != nil {
		return nil, err
	}
	hlog := hclog.New(&hclog.LoggerOptions{
		Name: "raft", Level: hclog.Info, JSONFormat: true, Output: opts.RaftLogOutput,
	})
	rc := raft.DefaultConfig()
	rc.LocalID = raft.ServerID(cfg.NodeID)
	rc.Logger = hlog
	if cfg.RaftHeartbeatTimeout > 0 {
		rc.HeartbeatTimeout = cfg.RaftHeartbeatTimeout
		rc.LeaderLeaseTimeout = cfg.RaftHeartbeatTimeout / 2
	}
	if cfg.RaftElectionTimeout > 0 {
		rc.ElectionTimeout = cfg.RaftElectionTimeout
	}
	if cfg.RaftSnapshotThreshold > 0 {
		rc.SnapshotThreshold = cfg.RaftSnapshotThreshold
		rc.TrailingLogs = cfg.RaftSnapshotThreshold
	}
	if cfg.RaftSnapshotInterval > 0 {
		rc.SnapshotInterval = cfg.RaftSnapshotInterval
	}

	adv, err := net.ResolveTCPAddr("tcp", cfg.RaftAdvertise)
	if err != nil {
		return nil, fmt.Errorf("resolve raft advertise address %q: %w", cfg.RaftAdvertise, err)
	}
	c.transport, err = raft.NewTCPTransportWithLogger(cfg.RaftAddr, adv, 3, 10*time.Second, hlog)
	if err != nil {
		return nil, fmt.Errorf("raft transport: %w", err)
	}
	c.store, err = raftboltdb.NewBoltStore(filepath.Join(cfg.DataDir, "raft.db"))
	if err != nil {
		c.transport.Close()
		return nil, fmt.Errorf("raft store: %w", err)
	}
	snaps, err := raft.NewFileSnapshotStoreWithLogger(cfg.DataDir, 2, hlog)
	if err != nil {
		c.closeStores()
		return nil, fmt.Errorf("snapshot store: %w", err)
	}
	if cfg.Bootstrap && len(peerList) > 0 {
		existing, err := raft.HasExistingState(c.store, c.store, snaps)
		if err != nil {
			c.closeStores()
			return nil, err
		}
		if !existing {
			var servers []raft.Server
			for _, p := range peerList {
				servers = append(servers, raft.Server{Suffrage: raft.Voter, ID: raft.ServerID(p.ID), Address: raft.ServerAddress(p.RaftAddr)})
			}
			if err := raft.BootstrapCluster(rc, c.store, c.store, snaps, c.transport, raft.Configuration{Servers: servers}); err != nil {
				c.closeStores()
				return nil, fmt.Errorf("bootstrap: %w", err)
			}
			c.log.Info("bootstrapped raft cluster", "peers", len(servers))
		}
	}
	c.raft, err = raft.NewRaft(rc, c.fsm, c.store, c.store, snaps, c.transport)
	if err != nil {
		c.closeStores()
		return nil, fmt.Errorf("raft: %w", err)
	}

	c.lis, err = net.Listen("tcp", cfg.ListenAddr)
	if err != nil {
		c.Stop()
		return nil, fmt.Errorf("listen %s: %w", cfg.ListenAddr, err)
	}
	c.grpcSrv = grpc.NewServer()
	pb.RegisterControllerServiceServer(c.grpcSrv, &service{c: c})
	c.wg.Add(3)
	go func() {
		defer c.wg.Done()
		if err := c.grpcSrv.Serve(c.lis); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			c.log.Error("grpc server stopped", "err", err)
		}
	}()
	go c.leadershipLoop()
	go c.metricsLoop()
	c.log.Info("controller started", "node_id", cfg.NodeID, "grpc", c.lis.Addr().String(), "raft", cfg.RaftAddr)
	return c, nil
}

func (c *Controller) closeStores() {
	if c.store != nil {
		_ = c.store.Close()
	}
	if c.transport != nil {
		_ = c.transport.Close()
	}
}

// Addr returns the bound gRPC address.
func (c *Controller) Addr() string { return c.lis.Addr().String() }

// NodeID returns this node's Raft id.
func (c *Controller) NodeID() string { return c.cfg.NodeID }

// FSM exposes the state machine (read-only use).
func (c *Controller) FSM() *FSM { return c.fsm }

// IsLeader reports whether this node is the leader and caught up.
func (c *Controller) IsLeader() bool {
	return c.raft.State() == raft.Leader && c.ready.Load()
}

// LeaderGRPCAddr returns the gRPC address of the current leader ("" if unknown).
func (c *Controller) LeaderGRPCAddr() string {
	_, id := c.raft.LeaderWithID()
	if id == "" {
		return ""
	}
	if p, ok := c.peers[string(id)]; ok {
		return p.GRPCAddr
	}
	return ""
}

// leadershipLoop tracks leadership changes. On becoming leader it waits for a
// Barrier (all earlier entries applied) and gives every broker a full session
// timeout of grace before liveness checks may fence it.
func (c *Controller) leadershipLoop() {
	defer c.wg.Done()
	ch := c.raft.LeaderCh()
	tick := time.NewTicker(250 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-c.stopCh:
			return
		case <-ch:
		case <-tick.C:
		}
		// LeaderCh notifications can be coalesced, so always re-check the state.
		isLeader := c.raft.State() == raft.Leader
		switch {
		case !isLeader && c.ready.Load():
			c.ready.Store(false)
			c.log.Info("lost controller leadership")
		case isLeader && !c.ready.Load():
			if err := c.raft.Barrier(10 * time.Second).Error(); err != nil {
				c.log.Error("barrier after election failed", "err", err)
				continue
			}
			c.hbMu.Lock()
			now := time.Now()
			c.lastHeartbeat = map[int32]time.Time{}
			_, brokers, _, _ := c.fsm.Metadata()
			for _, b := range brokers {
				c.lastHeartbeat[b.Id] = now
			}
			c.hbMu.Unlock()
			c.ready.Store(true)
			c.log.Info("became controller leader", "metadata_version", c.fsm.Version())
		}
	}
}

func (c *Controller) metricsLoop() {
	defer c.wg.Done()
	t := time.NewTicker(time.Second)
	defer t.Stop()
	for {
		select {
		case <-c.stopCh:
			return
		case <-t.C:
			if c.raft.State() == raft.Leader {
				c.m.RaftState.Set(1)
			} else {
				c.m.RaftState.Set(0)
			}
			if term, err := strconv.ParseUint(c.raft.Stats()["term"], 10, 64); err == nil {
				c.m.RaftTerm.Set(float64(term))
			}
			c.updateStateGauges()
		}
	}
}

func (c *Controller) updateStateGauges() {
	c.m.MetadataVersion.Set(float64(c.fsm.Version()))
	alive, offline := c.fsm.Counts()
	c.m.BrokersAlive.Set(float64(alive))
	c.m.OfflinePartitions.Set(float64(offline))
}

var errNotController = errors.New("not the controller leader")

// propose replicates cmd through Raft and returns the FSM result.
func (c *Controller) propose(ctx context.Context, cmd *Command) (*ApplyResult, error) {
	if !c.IsLeader() {
		return nil, errNotController
	}
	data, err := json.Marshal(cmd)
	if err != nil {
		return nil, err
	}
	timeout := 10 * time.Second
	if dl, ok := ctx.Deadline(); ok {
		if d := time.Until(dl); d < timeout {
			timeout = d
		}
	}
	start := time.Now()
	f := c.raft.Apply(data, timeout)
	if err := f.Error(); err != nil {
		if errors.Is(err, raft.ErrNotLeader) || errors.Is(err, raft.ErrLeadershipLost) {
			return nil, errNotController
		}
		return nil, err
	}
	c.m.RaftCommitSeconds.Observe(time.Since(start).Seconds())
	res, ok := f.Response().(*ApplyResult)
	if !ok {
		return nil, fmt.Errorf("unexpected apply response %T", f.Response())
	}
	return res, nil
}

// recordHeartbeat notes that a broker is alive.
func (c *Controller) recordHeartbeat(id int32) {
	c.hbMu.Lock()
	c.lastHeartbeat[id] = time.Now()
	c.hbMu.Unlock()
}

// Stop shuts the node down.
func (c *Controller) Stop() {
	if !c.stopped.CompareAndSwap(false, true) {
		return
	}
	close(c.stopCh)
	if c.grpcSrv != nil {
		c.grpcSrv.Stop()
	}
	if c.raft != nil {
		if err := c.raft.Shutdown().Error(); err != nil {
			c.log.Warn("raft shutdown", "err", err)
		}
	}
	c.wg.Wait()
	c.closeStores()
	c.log.Info("controller stopped")
}
