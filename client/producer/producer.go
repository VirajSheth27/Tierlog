// Package producer is the TierLog producer library.
//
// Milestone 3 provides synchronous sends: each Send/SendBatch call encodes
// one record batch per partition and waits for the broker's acknowledgement.
// Background batching (linger), async sends and full retry/backoff arrive in
// milestone 8.
package producer

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"

	"tierlog/client"
	pb "tierlog/gen/tierlog/v1"
	"tierlog/internal/storage"
)

// Acks settings.
const (
	AcksLeader = 1  // acknowledged once the leader has written the records
	AcksAll    = -1 // acknowledged once every in-sync replica has them
)

// Config configures a Producer.
type Config struct {
	Bootstrap      []string // broker addresses
	Acks           int      // AcksLeader or AcksAll (default AcksAll)
	RequestTimeout time.Duration
	Partitioner    Partitioner
	// Retries caps how many times a send is retried after a leadership or
	// transient error (default: unlimited within DeliveryTimeout; -1 = never retry).
	Retries int
	// DeliveryTimeout bounds the total time spent on one send including
	// retries (default 30s). It must cover a leader failover (one session timeout).
	DeliveryTimeout time.Duration
}

// Record is a record to send. Partition -1 lets the partitioner choose.
type Record struct {
	Topic     string
	Partition int32
	Key       []byte
	Value     []byte
	Headers   []storage.Header
	Timestamp time.Time // zero = now
}

// RecordMetadata reports where a record was written.
type RecordMetadata struct {
	Topic     string
	Partition int32
	Offset    int64
}

// Producer sends records to TierLog brokers. It is safe for concurrent use.
type Producer struct {
	cfg  Config
	pool *client.Pool
	meta *client.Metadata
}

// New creates a producer and loads initial metadata.
func New(ctx context.Context, cfg Config) (*Producer, error) {
	if len(cfg.Bootstrap) == 0 {
		return nil, errors.New("producer: no bootstrap brokers")
	}
	if cfg.Acks == 0 {
		cfg.Acks = AcksAll
	}
	if cfg.Acks != AcksLeader && cfg.Acks != AcksAll {
		return nil, fmt.Errorf("producer: acks must be 1 or -1, got %d", cfg.Acks)
	}
	if cfg.RequestTimeout <= 0 {
		cfg.RequestTimeout = 30 * time.Second
	}
	if cfg.Partitioner == nil {
		cfg.Partitioner = &DefaultPartitioner{}
	}
	if cfg.Retries == 0 {
		cfg.Retries = math.MaxInt32
	} else if cfg.Retries < 0 {
		cfg.Retries = 0
	}
	if cfg.DeliveryTimeout <= 0 {
		cfg.DeliveryTimeout = 30 * time.Second
	}
	pool := client.NewPool()
	p := &Producer{cfg: cfg, pool: pool, meta: client.NewMetadata(pool, cfg.Bootstrap)}
	if err := p.meta.Refresh(ctx); err != nil {
		pool.Close()
		return nil, err
	}
	return p, nil
}

// Metadata exposes the producer's metadata cache.
func (p *Producer) Metadata() *client.Metadata { return p.meta }

// Send sends one record and waits for the acknowledgement.
func (p *Producer) Send(ctx context.Context, r Record) (RecordMetadata, error) {
	md, err := p.SendBatch(ctx, []Record{r})
	if err != nil {
		return RecordMetadata{}, err
	}
	return md[0], nil
}

type group struct {
	topic     string
	partition int32
	idx       []int
	recs      []storage.Record
}

// SendBatch sends records, one batch per partition, and returns their
// metadata in input order. If any partition fails, the error is returned and
// records for other partitions may or may not have been written.
func (p *Producer) SendBatch(ctx context.Context, recs []Record) ([]RecordMetadata, error) {
	groups := map[string]*group{}
	var order []*group
	now := time.Now()
	for i, r := range recs {
		n, err := p.meta.EnsureTopic(ctx, r.Topic)
		if err != nil {
			return nil, err
		}
		part := r.Partition
		if part < 0 {
			part = p.cfg.Partitioner.Partition(r.Key, n)
		}
		if int(part) >= n {
			return nil, &client.Error{Code: pb.ErrorCode_UNKNOWN_TOPIC_OR_PARTITION, Message: fmt.Sprintf("%s-%d", r.Topic, part)}
		}
		key := fmt.Sprintf("%s\x00%d", r.Topic, part)
		g := groups[key]
		if g == nil {
			g = &group{topic: r.Topic, partition: part}
			groups[key] = g
			order = append(order, g)
		}
		ts := r.Timestamp
		if ts.IsZero() {
			ts = now
		}
		g.idx = append(g.idx, i)
		g.recs = append(g.recs, storage.Record{Timestamp: ts.UnixMilli(), Key: r.Key, Value: r.Value, Headers: r.Headers})
	}
	out := make([]RecordMetadata, len(recs))
	for _, g := range order {
		base, err := p.produce(ctx, g.topic, g.partition, g.recs)
		if err != nil {
			return nil, err
		}
		for j, i := range g.idx {
			out[i] = RecordMetadata{Topic: g.topic, Partition: g.partition, Offset: base + int64(j)}
		}
	}
	return out, nil
}

// produce sends one batch to the partition leader, refreshing metadata and
// retrying on leadership errors.
func (p *Producer) produce(ctx context.Context, topic string, partition int32, recs []storage.Record) (int64, error) {
	batch, err := storage.EncodeBatch(recs)
	if err != nil {
		return 0, err
	}
	var lastErr error
	deadline := time.Now().Add(p.cfg.DeliveryTimeout)
	backoff := 50 * time.Millisecond
	for attempt := 0; attempt <= p.cfg.Retries; attempt++ {
		if attempt > 0 {
			if time.Now().Add(backoff).After(deadline) {
				break
			}
			select {
			case <-ctx.Done():
				return 0, ctx.Err()
			case <-time.After(backoff):
			}
			if backoff < time.Second {
				backoff *= 2
			}
			_ = p.meta.Refresh(ctx)
		}
		addr, epoch, err := p.meta.Leader(topic, partition)
		if err != nil {
			lastErr = err
			continue
		}
		bc, err := p.pool.Broker(addr)
		if err != nil {
			lastErr = err
			continue
		}
		cctx, cancel := context.WithTimeout(ctx, p.cfg.RequestTimeout+5*time.Second)
		resp, err := bc.Produce(cctx, &pb.ProduceRequest{
			Topic: topic, Partition: partition, LeaderEpoch: epoch, Acks: int32(p.cfg.Acks),
			TimeoutMs: int32(p.cfg.RequestTimeout / time.Millisecond), Records: batch,
		})
		cancel()
		if err != nil {
			lastErr = err // transport error: broker may be down
			continue
		}
		if perr := client.FromProto(resp.Error); perr != nil {
			lastErr = perr
			if client.NeedsMetadataRefresh(perr) || client.IsTransient(perr) {
				continue
			}
			return 0, perr
		}
		return resp.BaseOffset, nil
	}
	return 0, lastErr
}

// Close releases connections.
func (p *Producer) Close() error {
	p.pool.Close()
	return nil
}
