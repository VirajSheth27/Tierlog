// Package producer is the TierLog producer library.
//
// Records are accumulated per partition and sent as one record batch when
// the batch reaches BatchSize bytes or Linger has passed since its first
// record. At most one request per partition is in flight, so records of a
// partition (and therefore of a key) keep their order, also across retries.
// Leadership errors refresh metadata and retry, which is how the producer
// finds the new leader after a failover. Delivery is at-least-once: a retried
// batch may be written twice.
package producer

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"tierlog/client"
	pb "tierlog/gen/tierlog/v1"
	"tierlog/internal/storage"
)

// Acks settings.
const (
	AcksLeader = 1  // acknowledged once the leader has written the records
	AcksAll    = -1 // acknowledged once every in-sync replica has them
)

// maxRequestBytes caps one batch (records keep queueing behind it).
const maxRequestBytes = 1 << 20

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
	// Linger is how long a batch waits for more records (default 5ms; 0 uses
	// the default, negative disables lingering).
	Linger time.Duration
	// BatchSize triggers a send once a partition has this many bytes queued (default 16 KiB).
	BatchSize int
	// Metrics, if set, receives the producer_* metrics.
	Metrics prometheus.Registerer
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

// Callback receives the outcome of an asynchronous send.
type Callback func(RecordMetadata, error)

type pending struct {
	rec storage.Record
	cb  Callback
}

type queueKey struct {
	topic     string
	partition int32
}

type queue struct {
	key      queueKey
	recs     []pending
	bytes    int
	timer    *time.Timer
	inflight bool
	forced   bool
}

// ErrClosed is returned for sends after Close.
var ErrClosed = errors.New("producer: closed")

// Producer sends records to TierLog brokers. It is safe for concurrent use.
type Producer struct {
	cfg  Config
	pool *client.Pool
	meta *client.Metadata
	m    *client.ProducerMetrics

	mu          sync.Mutex
	queues      map[queueKey]*queue
	closed      bool
	outstanding sync.WaitGroup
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
	if cfg.Linger == 0 {
		cfg.Linger = 5 * time.Millisecond
	} else if cfg.Linger < 0 {
		cfg.Linger = 0
	}
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = 16 << 10
	}
	pool := client.NewPool()
	p := &Producer{cfg: cfg, pool: pool, meta: client.NewMetadata(pool, cfg.Bootstrap),
		m: client.NewProducerMetrics(cfg.Metrics), queues: map[queueKey]*queue{}}
	if err := p.meta.RefreshWithRetry(ctx, 4); err != nil {
		pool.Close()
		return nil, err
	}
	return p, nil
}

// Metadata exposes the producer's metadata cache.
func (p *Producer) Metadata() *client.Metadata { return p.meta }

func recordSize(r storage.Record) int {
	n := 16 + len(r.Key) + len(r.Value)
	for _, h := range r.Headers {
		n += 4 + len(h.Key) + len(h.Value)
	}
	return n
}

// SendAsync queues a record and calls cb (from another goroutine) once it is
// acknowledged or has failed for good.
func (p *Producer) SendAsync(r Record, cb Callback) {
	if cb == nil {
		cb = func(RecordMetadata, error) {}
	}
	key, err := p.route(r)
	if err != nil {
		p.countError(err)
		cb(RecordMetadata{Topic: r.Topic, Partition: r.Partition}, err)
		return
	}
	ts := r.Timestamp
	if ts.IsZero() {
		ts = time.Now()
	}
	rec := storage.Record{Timestamp: ts.UnixMilli(), Key: r.Key, Value: r.Value, Headers: r.Headers}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		cb(RecordMetadata{Topic: r.Topic, Partition: key.partition}, ErrClosed)
		return
	}
	q := p.queues[key]
	if q == nil {
		q = &queue{key: key}
		p.queues[key] = q
	}
	p.outstanding.Add(1)
	q.recs = append(q.recs, pending{rec: rec, cb: cb})
	q.bytes += recordSize(rec)
	switch {
	case q.bytes >= p.cfg.BatchSize || p.cfg.Linger == 0:
		p.flushLocked(q)
	case q.timer == nil:
		q.timer = time.AfterFunc(p.cfg.Linger, func() {
			p.mu.Lock()
			defer p.mu.Unlock()
			q.timer = nil
			p.flushLocked(q)
		})
	}
}

// route picks the partition for a record.
func (p *Producer) route(r Record) (queueKey, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	n, err := p.meta.EnsureTopic(ctx, r.Topic)
	if err != nil {
		return queueKey{}, err
	}
	part := r.Partition
	if part < 0 {
		part = p.cfg.Partitioner.Partition(r.Key, n)
	}
	if int(part) >= n {
		return queueKey{}, &client.Error{Code: pb.ErrorCode_UNKNOWN_TOPIC_OR_PARTITION, Message: fmt.Sprintf("%s-%d", r.Topic, part)}
	}
	return queueKey{topic: r.Topic, partition: part}, nil
}

// flushLocked starts sending q's queued records unless a request is already
// in flight (it will continue when that one finishes).
func (p *Producer) flushLocked(q *queue) {
	if q.inflight || len(q.recs) == 0 {
		return
	}
	n, bytes := 0, 0
	for n < len(q.recs) && (n == 0 || bytes+recordSize(q.recs[n].rec) <= maxRequestBytes) {
		bytes += recordSize(q.recs[n].rec)
		n++
	}
	batch := append([]pending(nil), q.recs[:n]...)
	q.recs = append(q.recs[:0], q.recs[n:]...)
	q.bytes -= bytes
	if q.timer != nil && len(q.recs) == 0 {
		q.timer.Stop()
		q.timer = nil
	}
	q.inflight = true
	go p.sendBatch(q, batch)
}

func (p *Producer) sendBatch(q *queue, batch []pending) {
	recs := make([]storage.Record, len(batch))
	for i, b := range batch {
		recs[i] = b.rec
	}
	ctx, cancel := context.WithTimeout(context.Background(), p.cfg.DeliveryTimeout+p.cfg.RequestTimeout)
	base, err := p.produce(ctx, q.key.topic, q.key.partition, recs)
	cancel()
	if err != nil {
		p.countError(err)
	} else {
		p.m.RecordsSent.Add(float64(len(batch)))
	}
	for i, b := range batch {
		md := RecordMetadata{Topic: q.key.topic, Partition: q.key.partition, Offset: -1}
		if err == nil {
			md.Offset = base + int64(i)
		}
		b.cb(md, err)
		p.outstanding.Done()
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	q.inflight = false
	if len(q.recs) > 0 && (q.bytes >= p.cfg.BatchSize || q.timer == nil || q.forced) {
		p.flushLocked(q)
	}
	if len(q.recs) == 0 {
		q.forced = false
	}
}

func (p *Producer) countError(err error) {
	code := client.CodeOf(err).String()
	if client.CodeOf(err) == pb.ErrorCode_NONE {
		code = "TRANSPORT"
	}
	p.m.Errors.WithLabelValues(code).Inc()
}

// Send sends one record and waits for the acknowledgement.
func (p *Producer) Send(ctx context.Context, r Record) (RecordMetadata, error) {
	md, err := p.SendBatch(ctx, []Record{r})
	if err != nil {
		return RecordMetadata{}, err
	}
	return md[0], nil
}

// SendBatch sends records (batched per partition) and waits for all of
// them. Metadata is returned in input order. If any record fails, the first
// error is returned; other records may or may not have been written.
func (p *Producer) SendBatch(ctx context.Context, recs []Record) ([]RecordMetadata, error) {
	out := make([]RecordMetadata, len(recs))
	errs := make([]error, len(recs))
	var wg sync.WaitGroup
	wg.Add(len(recs))
	for i, r := range recs {
		i := i
		p.SendAsync(r, func(md RecordMetadata, err error) {
			out[i], errs[i] = md, err
			wg.Done()
		})
	}
	p.flushAll() // the caller is waiting: do not linger
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	for _, err := range errs {
		if err != nil {
			return nil, err
		}
	}
	return out, nil
}

func (p *Producer) flushAll() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, q := range p.queues {
		if len(q.recs) > 0 {
			q.forced = true
			p.flushLocked(q)
		}
	}
}

// Flush sends everything queued and waits until every outstanding record
// has been acknowledged or has failed.
func (p *Producer) Flush(ctx context.Context) error {
	p.flushAll()
	done := make(chan struct{})
	go func() { p.outstanding.Wait(); close(done) }()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// produce sends one batch to the partition leader, refreshing metadata and
// retrying on leadership and transient errors until DeliveryTimeout.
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
			p.m.Retries.Inc()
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

// Close sends everything queued, waits for it, and releases connections.
func (p *Producer) Close() error {
	ctx, cancel := context.WithTimeout(context.Background(), p.cfg.DeliveryTimeout+p.cfg.RequestTimeout)
	defer cancel()
	err := p.Flush(ctx)
	p.mu.Lock()
	p.closed = true
	p.mu.Unlock()
	p.pool.Close()
	return err
}
