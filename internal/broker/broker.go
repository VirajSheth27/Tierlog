// Package broker implements a TierLog broker: partition replicas, the gRPC
// BrokerService and the background loops that maintain them.
package broker

import (
	"errors"
	"fmt"
	"log/slog"
	"net"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"

	"tierlog/client"
	pb "tierlog/gen/tierlog/v1"
	"tierlog/internal/config"
	"tierlog/internal/failpoint"
	"tierlog/internal/metrics"
	"tierlog/internal/objstore"
	"tierlog/internal/storage"
	"tierlog/internal/tiered"
)

// Deps are the broker's injected collaborators. Tests create one set per
// simulated broker.
type Deps struct {
	Logger     *slog.Logger
	Metrics    *metrics.Broker
	Failpoints *failpoint.Registry
	// Store is the object store for tiered segments (nil = tiering disabled).
	Store objstore.Store
}

// Broker is a running TierLog broker.
type Broker struct {
	cfg  *config.Broker
	id   int32
	log  *slog.Logger
	m    *metrics.Broker
	fp   *failpoint.Registry
	self *pb.BrokerInfo

	store  objstore.Store
	reader *tiered.Reader

	meta atomic.Pointer[Snapshot]

	// ctrl is nil in standalone mode.
	ctrl             *client.ControllerClient
	ctrlPool         *client.Pool
	lastControllerOK atomic.Int64 // unix nanos of the last successful controller RPC
	refreshing       atomic.Bool
	selfFenceLogged  atomic.Bool

	// peerPool holds connections to other brokers (replica fetching).
	peerPool *client.Pool

	mu         sync.RWMutex
	partitions map[TP]*Partition

	grpcSrv *grpc.Server
	lis     net.Listener
	stopCh  chan struct{}
	wg      sync.WaitGroup
	stopped atomic.Bool
}

// New creates a broker; call Start to begin serving.
func New(cfg *config.Broker, deps Deps) (*Broker, error) {
	if deps.Logger == nil {
		deps.Logger = slog.New(slog.DiscardHandler)
	}
	if deps.Metrics == nil {
		deps.Metrics = metrics.NewBroker(metrics.NewRegistry())
	}
	b := &Broker{
		cfg: cfg, id: int32(cfg.ID), log: deps.Logger, m: deps.Metrics, fp: deps.Failpoints,
		partitions: map[TP]*Partition{},
		peerPool:   client.NewPool(),
		stopCh:     make(chan struct{}),
	}
	b.meta.Store(NewSnapshot(0, nil, nil, nil, nil))
	if deps.Store != nil {
		cache, err := tiered.NewCache(filepath.Join(cfg.DataDir, "remote-cache"), cfg.RemoteCacheBytes)
		if err != nil {
			return nil, fmt.Errorf("remote cache: %w", err)
		}
		b.store = deps.Store
		b.reader = &tiered.Reader{Store: deps.Store, Cache: cache, ChunkSize: int64(cfg.RemoteChunkBytes),
			OnHit: b.m.RemoteCacheHits.Inc, OnMiss: b.m.RemoteCacheMisses.Inc}
	}
	return b, nil
}

// Start listens on the configured address and starts background loops.
func (b *Broker) Start() error {
	lis, err := net.Listen("tcp", b.cfg.ListenAddr)
	if err != nil {
		return fmt.Errorf("listen %s: %w", b.cfg.ListenAddr, err)
	}
	b.lis = lis
	adv := ResolveAdvertised(b.cfg.AdvertisedAddr, lis.Addr().String())
	b.self = &pb.BrokerInfo{Id: b.id, Addr: adv, AdminAddr: b.cfg.AdvertisedAdmin, ExternalAddr: b.cfg.ExternalAddr, Incarnation: uint64(time.Now().UnixNano())}

	b.grpcSrv = grpc.NewServer(grpc.MaxRecvMsgSize(32<<20), grpc.MaxSendMsgSize(32<<20))
	pb.RegisterBrokerServiceServer(b.grpcSrv, &service{b: b})
	b.wg.Add(1)
	go func() {
		defer b.wg.Done()
		if err := b.grpcSrv.Serve(lis); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			b.log.Error("grpc server stopped", "err", err)
		}
	}()

	if b.cfg.Standalone {
		topics, err := config.ParseTopicSpecs(b.cfg.StandaloneTopics)
		if err != nil {
			return err
		}
		if err := b.ApplyMetadata(StandaloneSnapshot(b.self, topics)); err != nil {
			return err
		}
	} else {
		b.ctrlPool = client.NewPool()
		b.ctrl = client.NewControllerClient(b.ctrlPool, b.cfg.ControllerAddrs)
		b.lastControllerOK.Store(time.Now().UnixNano())
		b.wg.Add(1)
		go b.controllerLoop()
		if b.store != nil {
			b.wg.Add(1)
			go b.tierLoop()
		}
	}
	b.wg.Add(1)
	go b.maintenanceLoop()
	b.log.Info("broker serving", "addr", lis.Addr().String(), "advertised", adv, "standalone", b.cfg.Standalone)
	return nil
}

// ResolveAdvertised fills in what an advertised address leaves open: a missing
// or zero port becomes the bound port, and a wildcard host becomes localhost.
func ResolveAdvertised(adv, bound string) string {
	_, bport, _ := net.SplitHostPort(bound)
	host, port, err := net.SplitHostPort(adv)
	if err != nil {
		host, port = "", ""
	}
	if port == "" || port == "0" {
		port = bport
	}
	if host == "" || host == "0.0.0.0" || host == "::" {
		host = "localhost"
	}
	return net.JoinHostPort(host, port)
}

// Addr returns the bound gRPC address.
func (b *Broker) Addr() string { return b.lis.Addr().String() }

// ID returns the broker id.
func (b *Broker) ID() int32 { return b.id }

// Info returns this broker's advertised identity.
func (b *Broker) Info() *pb.BrokerInfo { return b.self }

// Metadata returns the current metadata snapshot.
func (b *Broker) Metadata() *Snapshot { return b.meta.Load() }

// Partition returns the local replica of tp, if any.
func (b *Broker) Partition(tp TP) *Partition {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.partitions[tp]
}

// ApplyMetadata installs a new snapshot: creates replicas assigned to this
// broker, updates leader/follower roles and closes replicas no longer assigned.
func (b *Broker) ApplyMetadata(s *Snapshot) error {
	if old := b.meta.Load(); old != nil && s.Version < old.Version {
		return nil
	}
	b.meta.Store(s)
	b.mu.Lock()
	defer b.mu.Unlock()
	var errs []error
	for tp, st := range s.Partitions {
		if !contains(st.Replicas, b.id) {
			continue
		}
		p := b.partitions[tp]
		if p == nil {
			l, info, err := storage.Open(filepath.Join(b.cfg.DataDir, tp.String()), storage.Options{
				SegmentBytes:       b.cfg.SegmentBytes,
				SegmentMaxAge:      b.cfg.SegmentMaxAge,
				IndexIntervalBytes: b.cfg.IndexIntervalBytes,
				FlushEveryWrite:    b.cfg.FlushEveryWrite,
				Failpoints:         b.fp,
				Logger:             b.log.With("topic", tp.Topic, "partition", tp.Partition),
			})
			if err != nil {
				errs = append(errs, fmt.Errorf("open %s: %w", tp, err))
				continue
			}
			if info.TruncatedBytes > 0 {
				b.m.RecoveryTruncatedBytes.Add(float64(info.TruncatedBytes))
			}
			p = newPartition(tp, b.id, l, b.fp)
			b.partitions[tp] = p
		}
		oldEpoch := p.view().leaderEpoch
		becameLeader, becameFollower := p.applyState(st, s.MinISR(tp.Topic, b.cfg.DefaultMinISR), time.Now())
		if becameLeader {
			b.stopFetcher(p)
		} else if becameFollower {
			b.startFetcher(p)
		}
		if becameLeader || becameFollower {
			if oldEpoch >= 0 {
				b.m.LeaderChanges.WithLabelValues(tp.Topic, metrics.P(tp.Partition)).Inc()
			}
			b.log.Info("partition role change", "topic", tp.Topic, "partition", tp.Partition,
				"leader", st.Leader, "leader_epoch", st.LeaderEpoch, "is_leader", becameLeader)
		}
	}
	for tp, p := range b.partitions {
		if st, ok := s.Partitions[tp]; !ok || !contains(st.Replicas, b.id) {
			b.stopFetcher(p)
			_ = p.close()
			delete(b.partitions, tp)
			b.m.ForgetPartition(tp.Topic, tp.Partition)
		}
	}
	return errors.Join(errs...)
}

// maintenanceLoop flushes logs, rolls idle segments and refreshes gauges.
func (b *Broker) maintenanceLoop() {
	defer b.wg.Done()
	flush := time.NewTicker(b.cfg.FlushInterval)
	defer flush.Stop()
	gauges := time.NewTicker(time.Second)
	defer gauges.Stop()
	isrEvery := b.cfg.ReplicaLagTimeMax / 4
	if isrEvery < 100*time.Millisecond {
		isrEvery = 100 * time.Millisecond
	}
	isrCheck := time.NewTicker(isrEvery)
	defer isrCheck.Stop()
	for {
		select {
		case <-b.stopCh:
			return
		case <-flush.C:
			for _, p := range b.snapshotPartitions() {
				if err := p.log.Flush(); err != nil && !errors.Is(err, storage.ErrClosed) {
					b.log.Error("flush failed", "topic", p.Topic, "partition", p.Partition, "err", err)
				}
				_ = p.log.MaybeRollByAge()
			}
		case <-gauges.C:
			b.updateGauges()
		case <-isrCheck.C:
			b.checkISR()
		}
	}
}

func (b *Broker) snapshotPartitions() []*Partition {
	b.mu.RLock()
	defer b.mu.RUnlock()
	out := make([]*Partition, 0, len(b.partitions))
	for _, p := range b.partitions {
		out = append(out, p)
	}
	return out
}

func (b *Broker) updateGauges() {
	for _, p := range b.snapshotPartitions() {
		t, pn := p.Topic, metrics.P(p.Partition)
		v := p.view()
		b.m.PartitionLeaderEpoch.WithLabelValues(t, pn).Set(float64(v.leaderEpoch))
		b.m.PartitionHW.WithLabelValues(t, pn).Set(float64(p.log.HighWatermark()))
		b.m.PartitionLEO.WithLabelValues(t, pn).Set(float64(p.log.LogEndOffset()))
		if v.isLeader {
			b.m.PartitionISRSize.WithLabelValues(t, pn).Set(float64(len(v.isr)))
			under := 0.0
			if len(v.isr) < len(v.replicas) {
				under = 1
			}
			b.m.PartitionUnderReplicated.WithLabelValues(t, pn).Set(under)
			for id, lag := range p.replicaLags() {
				b.m.ReplicaLagOffsets.WithLabelValues(t, pn, metrics.P(id)).Set(float64(lag))
			}
			if b.store != nil {
				rb, rn := b.remoteSizes(p)
				b.m.StorageBytes.WithLabelValues(t, pn, metrics.TierRemote).Set(float64(rb))
				b.m.Segments.WithLabelValues(t, pn, metrics.TierRemote).Set(float64(rn))
			}
		} else {
			// Leader-only series: drop them so a deposed leader does not keep
			// reporting stale values (dashboards sum these across brokers).
			b.m.ForgetLeaderSeries(t, p.Partition)
		}
		var bytes int64
		segs := p.log.Segments()
		for _, s := range segs {
			bytes += s.Size
		}
		b.m.StorageBytes.WithLabelValues(t, pn, metrics.TierLocal).Set(float64(bytes))
		b.m.Segments.WithLabelValues(t, pn, metrics.TierLocal).Set(float64(len(segs)))
	}
}

// Stop shuts the broker down gracefully, flushing every log.
func (b *Broker) Stop() {
	b.shutdown(true)
}

// Kill stops the broker abruptly without flushing (simulates a crash in
// in-process tests).
func (b *Broker) Kill() {
	b.shutdown(false)
}

func (b *Broker) shutdown(graceful bool) {
	if !b.stopped.CompareAndSwap(false, true) {
		return
	}
	close(b.stopCh)
	if b.grpcSrv != nil {
		if graceful {
			done := make(chan struct{})
			go func() { b.grpcSrv.GracefulStop(); close(done) }()
			select {
			case <-done:
			case <-time.After(3 * time.Second):
				b.grpcSrv.Stop()
			}
		} else {
			b.grpcSrv.Stop()
		}
	}
	b.wg.Wait()
	if b.ctrlPool != nil {
		b.ctrlPool.Close()
	}
	b.peerPool.Close()
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, p := range b.partitions {
		b.stopFetcher(p)
	}
	for tp, p := range b.partitions {
		p.purgatory.FailAll(errors.New("broker stopping"))
		if graceful {
			_ = p.close()
		} else {
			p.log.Abandon()
		}
		delete(b.partitions, tp)
	}
	b.log.Info("broker stopped", "graceful", graceful)
}

// Healthy reports whether the broker is serving and in contact with the
// controller (always true once started in standalone mode).
func (b *Broker) Healthy() error {
	if b.stopped.Load() {
		return errors.New("stopped")
	}
	if b.ctrl == nil {
		return nil
	}
	if b.meta.Load().Version == 0 {
		return errors.New("waiting for metadata from the controller")
	}
	if b.selfFenced() {
		return errors.New("no controller contact within the session timeout")
	}
	return nil
}
