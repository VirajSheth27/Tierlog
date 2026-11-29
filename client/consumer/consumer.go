// Package consumer is the TierLog consumer library.
//
// Milestone 3 supports manual assignment: Assign partitions, Seek to any
// offset and Poll. Consumer groups with committed offsets arrive in
// milestone 8.
package consumer

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"tierlog/client"
	pb "tierlog/gen/tierlog/v1"
	"tierlog/internal/storage"
)

// Offset reset policies used when a partition has no position or its
// position is out of range.
const (
	ResetEarliest = "earliest"
	ResetLatest   = "latest"
	ResetNone     = "none"
)

// Config configures a Consumer.
type Config struct {
	Bootstrap       []string
	MaxBytes        int           // per partition per fetch (default 1 MiB)
	MaxWait         time.Duration // long-poll time when no data is available (default 500ms)
	AutoOffsetReset string        // earliest (default), latest or none

	// Group enables consumer-group mode: partitions of Topics are assigned
	// by the group coordinator and positions start from committed offsets.
	Group  string
	Topics []string
	// Controllers are the controller addresses (default: as reported by brokers).
	Controllers []string
	// SessionTimeout: the member is dropped if it stops heartbeating (default 10s).
	SessionTimeout time.Duration
	// HeartbeatInterval between group heartbeats (default 1s).
	HeartbeatInterval time.Duration
	// DisableAutoCommit turns off committing positions every AutoCommitInterval,
	// before a rebalance and on Close.
	DisableAutoCommit  bool
	AutoCommitInterval time.Duration // default 1s
	// Metrics, if set, receives the consumer_* metrics (lag per partition).
	Metrics prometheus.Registerer
}

// TopicPartition names a partition.
type TopicPartition struct {
	Topic     string
	Partition int32
}

func (tp TopicPartition) String() string { return fmt.Sprintf("%s-%d", tp.Topic, tp.Partition) }

// Record is a consumed record.
type Record struct {
	Topic       string
	Partition   int32
	Offset      int64
	Timestamp   time.Time
	Key         []byte
	Value       []byte
	Headers     []storage.Header
	LeaderEpoch int32
}

// Consumer reads records from assigned partitions. Poll must not be called
// concurrently; other methods are safe for concurrent use.
type Consumer struct {
	cfg  Config
	pool *client.Pool
	meta *client.Metadata

	mu        sync.Mutex
	assigned  []TopicPartition
	positions map[TopicPartition]int64
	hw        map[TopicPartition]int64

	m     *client.ConsumerMetrics
	group *groupState // nil without a group
}

// New creates a consumer and loads initial metadata.
func New(ctx context.Context, cfg Config) (*Consumer, error) {
	if len(cfg.Bootstrap) == 0 {
		return nil, errors.New("consumer: no bootstrap brokers")
	}
	if cfg.MaxBytes <= 0 {
		cfg.MaxBytes = 1 << 20
	}
	if cfg.MaxWait <= 0 {
		cfg.MaxWait = 500 * time.Millisecond
	}
	switch cfg.AutoOffsetReset {
	case "":
		cfg.AutoOffsetReset = ResetEarliest
	case ResetEarliest, ResetLatest, ResetNone:
	default:
		return nil, fmt.Errorf("consumer: bad AutoOffsetReset %q", cfg.AutoOffsetReset)
	}
	pool := client.NewPool()
	c := &Consumer{cfg: cfg, pool: pool, meta: client.NewMetadata(pool, cfg.Bootstrap),
		positions: map[TopicPartition]int64{}, hw: map[TopicPartition]int64{}}
	c.m = client.NewConsumerMetrics(cfg.Metrics)
	if err := c.meta.RefreshWithRetry(ctx, 4); err != nil {
		pool.Close()
		return nil, err
	}
	if cfg.Group != "" {
		if err := c.startGroup(); err != nil {
			pool.Close()
			return nil, err
		}
	}
	return c, nil
}

// Metadata exposes the consumer's metadata cache.
func (c *Consumer) Metadata() *client.Metadata { return c.meta }

// PartitionsFor returns every partition of topic.
func (c *Consumer) PartitionsFor(ctx context.Context, topic string) ([]TopicPartition, error) {
	n, err := c.meta.EnsureTopic(ctx, topic)
	if err != nil {
		return nil, err
	}
	out := make([]TopicPartition, n)
	for i := range out {
		out[i] = TopicPartition{Topic: topic, Partition: int32(i)}
	}
	return out, nil
}

// Assign replaces the set of partitions this consumer reads. Positions of
// partitions that stay assigned are kept.
func (c *Consumer) Assign(tps ...TopicPartition) {
	c.mu.Lock()
	defer c.mu.Unlock()
	keep := map[TopicPartition]bool{}
	for _, tp := range tps {
		keep[tp] = true
	}
	for tp := range c.positions {
		if !keep[tp] {
			delete(c.positions, tp)
			delete(c.hw, tp)
		}
	}
	c.assigned = append([]TopicPartition(nil), tps...)
	sort.Slice(c.assigned, func(i, j int) bool {
		if c.assigned[i].Topic != c.assigned[j].Topic {
			return c.assigned[i].Topic < c.assigned[j].Topic
		}
		return c.assigned[i].Partition < c.assigned[j].Partition
	})
}

// Assignment returns the assigned partitions.
func (c *Consumer) Assignment() []TopicPartition {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]TopicPartition(nil), c.assigned...)
}

// Seek sets the next offset to read for tp.
func (c *Consumer) Seek(tp TopicPartition, offset int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.positions[tp] = offset
}

// Position returns the next offset to read for tp, if known.
func (c *Consumer) Position(tp TopicPartition) (int64, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	o, ok := c.positions[tp]
	return o, ok
}

// HighWatermark returns the last high watermark seen for tp (-1 if none).
func (c *Consumer) HighWatermark(tp TopicPartition) int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	if hw, ok := c.hw[tp]; ok {
		return hw
	}
	return -1
}

// SeekToBeginning moves tp to its earliest offset (which may be in object storage).
func (c *Consumer) SeekToBeginning(ctx context.Context, tp TopicPartition) error {
	o, err := c.ListOffset(ctx, tp, pb.OffsetSpec_EARLIEST, 0)
	if err != nil {
		return err
	}
	c.Seek(tp, o)
	return nil
}

// SeekToEnd moves tp to its high watermark.
func (c *Consumer) SeekToEnd(ctx context.Context, tp TopicPartition) error {
	o, err := c.ListOffset(ctx, tp, pb.OffsetSpec_LATEST, 0)
	if err != nil {
		return err
	}
	c.Seek(tp, o)
	return nil
}

// ListOffset asks the partition leader for an offset.
func (c *Consumer) ListOffset(ctx context.Context, tp TopicPartition, spec pb.OffsetSpec, tsMs int64) (int64, error) {
	resp, err := c.ListOffsets(ctx, tp, spec, tsMs)
	if err != nil {
		return 0, err
	}
	return resp.Offset, nil
}

// ListOffsets returns the full ListOffsets response from the partition leader.
func (c *Consumer) ListOffsets(ctx context.Context, tp TopicPartition, spec pb.OffsetSpec, tsMs int64) (*pb.ListOffsetsResponse, error) {
	var lastErr error
	// Retry through leader changes (a failover takes about one session timeout).
	deadline := time.Now().Add(30 * time.Second)
	backoff := 50 * time.Millisecond
	for attempt := 0; time.Now().Before(deadline); attempt++ {
		if attempt > 0 {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(backoff):
			}
			if backoff < time.Second {
				backoff *= 2
			}
			_ = c.meta.Refresh(ctx)
		}
		addr, epoch, err := c.meta.Leader(tp.Topic, tp.Partition)
		if err != nil {
			lastErr = err
			continue
		}
		bc, err := c.pool.Broker(addr)
		if err != nil {
			lastErr = err
			continue
		}
		cctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		resp, err := bc.ListOffsets(cctx, &pb.ListOffsetsRequest{
			Topic: tp.Topic, Partition: tp.Partition, Spec: spec, TimestampMs: tsMs, CurrentLeaderEpoch: epoch})
		cancel()
		if err != nil {
			lastErr = err
			continue
		}
		if perr := client.FromProto(resp.Error); perr != nil {
			lastErr = perr
			if client.NeedsMetadataRefresh(perr) || client.IsTransient(perr) {
				continue
			}
			return nil, perr
		}
		return resp, nil
	}
	return nil, lastErr
}

// Poll fetches from every assigned partition in parallel and returns the
// records received (possibly none after MaxWait). Positions advance past the
// returned records. Leadership changes are handled by refreshing metadata;
// such errors are not returned.
func (c *Consumer) Poll(ctx context.Context) ([]Record, error) {
	if c.group != nil {
		if err := c.groupPoll(ctx); err != nil {
			return nil, err
		}
	}
	tps := c.Assignment()
	if len(tps) == 0 {
		if c.group != nil {
			// No partitions for this member right now (more members than partitions).
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(c.cfg.MaxWait):
			}
			return nil, nil
		}
		return nil, errors.New("consumer: no partitions assigned")
	}
	type result struct {
		recs []Record
		err  error
	}
	results := make([]result, len(tps))
	var wg sync.WaitGroup
	for i, tp := range tps {
		wg.Add(1)
		go func(i int, tp TopicPartition) {
			defer wg.Done()
			recs, err := c.fetchOne(ctx, tp)
			results[i] = result{recs, err}
		}(i, tp)
	}
	wg.Wait()
	var out []Record
	var errs []error
	refresh := false
	for i, r := range results {
		out = append(out, r.recs...)
		if r.err != nil {
			if client.NeedsMetadataRefresh(r.err) || client.IsTransient(r.err) {
				refresh = true
				continue
			}
			errs = append(errs, fmt.Errorf("%s: %w", tps[i], r.err))
		}
	}
	if refresh {
		_ = c.meta.Refresh(ctx)
	}
	if ctx.Err() != nil {
		return out, ctx.Err()
	}
	return out, errors.Join(errs...)
}

func (c *Consumer) resolvePosition(ctx context.Context, tp TopicPartition) (int64, error) {
	if o, ok := c.Position(tp); ok {
		return o, nil
	}
	var spec pb.OffsetSpec
	switch c.cfg.AutoOffsetReset {
	case ResetEarliest:
		spec = pb.OffsetSpec_EARLIEST
	case ResetLatest:
		spec = pb.OffsetSpec_LATEST
	default:
		return 0, fmt.Errorf("consumer: no position for %s and AutoOffsetReset=none", tp)
	}
	o, err := c.ListOffset(ctx, tp, spec, 0)
	if err != nil {
		return 0, err
	}
	c.Seek(tp, o)
	return o, nil
}

func (c *Consumer) fetchOne(ctx context.Context, tp TopicPartition) ([]Record, error) {
	pos, err := c.resolvePosition(ctx, tp)
	if err != nil {
		return nil, err
	}
	addr, epoch, err := c.meta.Leader(tp.Topic, tp.Partition)
	if err != nil {
		return nil, err
	}
	bc, err := c.pool.Broker(addr)
	if err != nil {
		return nil, err
	}
	cctx, cancel := context.WithTimeout(ctx, c.cfg.MaxWait+10*time.Second)
	defer cancel()
	resp, err := bc.Fetch(cctx, &pb.FetchRequest{
		Topic: tp.Topic, Partition: tp.Partition, Offset: pos, MaxBytes: int32(c.cfg.MaxBytes),
		CurrentLeaderEpoch: epoch, ReplicaId: -1, LastFetchedEpoch: -1,
		MaxWaitMs: int32(c.cfg.MaxWait / time.Millisecond),
	})
	if err != nil {
		return nil, err
	}
	if perr := client.FromProto(resp.Error); perr != nil {
		if client.CodeOf(perr) == pb.ErrorCode_OFFSET_OUT_OF_RANGE && c.cfg.AutoOffsetReset != ResetNone {
			c.mu.Lock()
			delete(c.positions, tp)
			c.mu.Unlock()
		}
		return nil, perr
	}
	recs, next, err := decode(tp, resp.Records, pos)
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if cur, ok := c.positions[tp]; ok && cur == pos {
		c.positions[tp] = next
	}
	c.hw[tp] = resp.HighWatermark
	if p, ok := c.positions[tp]; ok {
		c.m.Lag.WithLabelValues(tp.Topic, strconv.Itoa(int(tp.Partition))).Set(float64(resp.HighWatermark - p))
	}
	c.m.RecordsConsumed.WithLabelValues(tp.Topic).Add(float64(len(recs)))
	return recs, nil
}

// decode turns fetched batches into records, skipping offsets before pos
// (a fetch returns whole batches, which may start before pos).
func decode(tp TopicPartition, data []byte, pos int64) ([]Record, int64, error) {
	batches, err := storage.SplitBatches(data)
	if err != nil {
		return nil, pos, err
	}
	next := pos
	var out []Record
	for _, b := range batches {
		recs, err := b.Records()
		if err != nil {
			return nil, pos, err
		}
		for _, r := range recs {
			if r.Offset < pos {
				continue
			}
			out = append(out, Record{Topic: tp.Topic, Partition: tp.Partition, Offset: r.Offset,
				Timestamp: time.UnixMilli(r.Timestamp), Key: r.Key, Value: r.Value, Headers: r.Headers,
				LeaderEpoch: b.LeaderEpoch()})
		}
		if b.NextOffset() > next {
			next = b.NextOffset()
		}
	}
	return out, next, nil
}

// Close releases connections.
func (c *Consumer) Close() error {
	var err error
	if c.group != nil {
		err = c.closeGroup()
	}
	c.pool.Close()
	return err
}
