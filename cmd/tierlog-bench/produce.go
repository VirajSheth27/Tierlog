package main

import (
	"bufio"
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"tierlog/client"
	"tierlog/client/producer"
	"tierlog/internal/config"
)

type produceSummary struct {
	Run             string         `json:"run"`
	Topic           string         `json:"topic"`
	Acks            string         `json:"acks"`
	TargetRate      float64        `json:"target_rate_per_s"` // 0 = as fast as possible
	SizeBytes       int            `json:"size_bytes"`
	Producers       int            `json:"producers"`
	MaxInflight     int            `json:"max_inflight"`
	DurationS       float64        `json:"duration_s"`
	WarmupS         float64        `json:"warmup_s"`
	Attempted       int64          `json:"attempted"`
	Skipped         int64          `json:"skipped_client_backpressure"`
	Acked           int64          `json:"acked"`
	Failed          int64          `json:"failed"`
	Unresolved      int64          `json:"unresolved_at_exit"`
	FailedByCode    map[string]int `json:"failed_by_code"`
	AckedPerSec     float64        `json:"acked_per_s"`       // after warmup
	MBPerSec        float64        `json:"acked_mb_per_s"`    // after warmup
	Latency         Percentiles    `json:"latency"`           // after warmup, send -> ack
	LatencyAll      Percentiles    `json:"latency_including_warmup"`
	StartUnixMs     int64          `json:"start_unix_ms"`
	EndUnixMs       int64          `json:"end_unix_ms"`
}

// secondStats is one row of timeseries.csv.
type secondStats struct {
	sent, acked, failed int64
	lat                 []int64
}

func runProduce(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("produce", flag.ContinueOnError)
	boot := fs.String("bootstrap", defaultBootstrap(), "comma-separated broker addresses")
	topic := fs.String("topic", "", "topic (must exist; required)")
	rate := fs.Float64("rate", 1000, "target records/s across all producers (0 = as fast as max-inflight allows)")
	duration := fs.Duration("duration", 60*time.Second, "how long to send")
	warmup := fs.Duration("warmup", 10*time.Second, "excluded from throughput/latency summary")
	size := fs.Int("size", 1024, "value size in bytes (minimum is the header length)")
	acks := fs.String("acks", "all", "all or 1")
	producers := fs.Int("producers", 1, "independent producer clients (each has its own connections)")
	maxInflight := fs.Int("max-inflight", 50000, "cap on unacknowledged records; sends beyond it are skipped and counted")
	linger := fs.Duration("linger", 5*time.Millisecond, "producer linger")
	batchBytes := fs.Int("batch-bytes", 64<<10, "producer batch size in bytes")
	deliveryTimeout := fs.Duration("delivery-timeout", 30*time.Second, "producer delivery timeout per record (must cover a failover)")
	run := fs.String("run", "", "run id embedded in every record (default: time-based)")
	out := fs.String("out", "", "output directory (required)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *topic == "" || *out == "" {
		return errors.New("--topic and --out are required")
	}
	if *run == "" {
		*run = "r" + strconv.FormatInt(time.Now().UnixMilli(), 36)
	}
	a := producer.AcksAll
	switch *acks {
	case "all", "-1":
		*acks = "all"
	case "1":
		a = producer.AcksLeader
	default:
		return fmt.Errorf("--acks must be all or 1")
	}
	if *producers < 1 {
		*producers = 1
	}
	if err := os.MkdirAll(*out, 0o755); err != nil {
		return err
	}

	ps := make([]*producer.Producer, *producers)
	for i := range ps {
		p, err := producer.New(ctx, producer.Config{
			Bootstrap:       config.SplitList(*boot),
			Acks:            a,
			DeliveryTimeout: *deliveryTimeout,
			Linger:          *linger,
			BatchSize:       *batchBytes,
		})
		if err != nil {
			return fmt.Errorf("producer %d: %w", i, err)
		}
		ps[i] = p
	}

	ackFile, err := os.Create(filepath.Join(*out, "acked.csv"))
	if err != nil {
		return err
	}
	defer ackFile.Close()
	ackW := bufio.NewWriterSize(ackFile, 1<<20)
	fmt.Fprintln(ackW, "run,seq,partition,offset,send_unix_us,ack_unix_us,latency_us")

	header := func(seq int64) string { return *run + ":" + strconv.FormatInt(seq, 10) + "|" }
	filler := make([]byte, *size)
	for i := range filler {
		filler[i] = 'a' + byte(i%26)
	}

	var (
		mu          sync.Mutex
		secs        = map[int64]*secondStats{}
		failedBy    = map[string]int{}
		allLat      []int64
		steadyLat   []int64
		ackedSteady int64
		inflight    atomic.Int64
		attempted   atomic.Int64
		skipped     atomic.Int64
		acked       atomic.Int64
		failed      atomic.Int64
		wg          sync.WaitGroup
	)
	start := time.Now()
	sec := func(t time.Time) *secondStats {
		k := int64(t.Sub(start) / time.Second)
		s := secs[k]
		if s == nil {
			s = &secondStats{}
			secs[k] = s
		}
		return s
	}

	send := func(seq int64) {
		v := make([]byte, *size)
		copy(v, filler)
		h := header(seq)
		copy(v, h)
		if len(h) > len(v) {
			v = []byte(h)
		}
		sentAt := time.Now()
		inflight.Add(1)
		attempted.Add(1)
		wg.Add(1)
		mu.Lock()
		sec(sentAt).sent++
		mu.Unlock()
		p := ps[seq%int64(len(ps))]
		p.SendAsync(producer.Record{Topic: *topic, Partition: -1, Value: v}, func(md producer.RecordMetadata, err error) {
			defer wg.Done()
			defer inflight.Add(-1)
			now := time.Now()
			latUs := now.Sub(sentAt).Microseconds()
			mu.Lock()
			defer mu.Unlock()
			s := sec(now)
			if err != nil {
				failed.Add(1)
				s.failed++
				code := client.CodeOf(err).String()
				if code == "NONE" {
					code = err.Error()
					if len(code) > 60 {
						code = code[:60]
					}
				}
				failedBy[code]++
				return
			}
			acked.Add(1)
			s.acked++
			s.lat = append(s.lat, latUs)
			allLat = append(allLat, latUs)
			if sentAt.Sub(start) >= *warmup {
				steadyLat = append(steadyLat, latUs)
				ackedSteady++
			}
			fmt.Fprintf(ackW, "%s,%d,%d,%d,%d,%d,%d\n", *run, seq, md.Partition, md.Offset,
				sentAt.UnixMicro(), now.UnixMicro(), latUs)
		})
	}

	fmt.Fprintf(os.Stderr, "run %s: topic=%s rate=%.0f/s acks=%s size=%dB duration=%s producers=%d\n",
		*run, *topic, *rate, *acks, *size, *duration, *producers)
	deadline := start.Add(*duration)
	var seq int64
	tick := time.NewTicker(time.Millisecond)
	progress := time.NewTicker(5 * time.Second)
loop:
	for {
		select {
		case <-ctx.Done():
			break loop
		case <-progress.C:
			fmt.Fprintf(os.Stderr, "  t=%3.0fs acked=%d failed=%d inflight=%d skipped=%d\n",
				time.Since(start).Seconds(), acked.Load(), failed.Load(), inflight.Load(), skipped.Load())
		case now := <-tick.C:
			if now.After(deadline) {
				break loop
			}
			if *rate > 0 {
				// Open loop: send whatever the schedule says is due by now.
				due := int64(now.Sub(start).Seconds()*(*rate)) - seq
				for ; due > 0; due-- {
					if inflight.Load() >= int64(*maxInflight) {
						skipped.Add(due)
						seq += due
						break
					}
					send(seq)
					seq++
				}
			} else {
				// Closed loop: keep max-inflight records outstanding.
				for inflight.Load() < int64(*maxInflight) {
					send(seq)
					seq++
				}
			}
		}
	}
	tick.Stop()
	progress.Stop()
	sendEnd := time.Now()

	// Let outstanding records finish (bounded by the delivery timeout).
	flushCtx, cancel := context.WithTimeout(context.Background(), *deliveryTimeout+10*time.Second)
	defer cancel()
	for _, p := range ps {
		_ = p.Flush(flushCtx)
	}
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-flushCtx.Done():
		fmt.Fprintln(os.Stderr, "warning: some records were still unacknowledged at exit")
	}
	for _, p := range ps {
		_ = p.Close()
	}

	mu.Lock()
	defer mu.Unlock()
	if err := ackW.Flush(); err != nil {
		return err
	}

	// timeseries.csv: one row per second since start.
	tsFile, err := os.Create(filepath.Join(*out, "timeseries.csv"))
	if err != nil {
		return err
	}
	defer tsFile.Close()
	tw := bufio.NewWriter(tsFile)
	fmt.Fprintln(tw, "second,unix_ms,sent,acked,failed,p50_ms,p99_ms")
	var last int64
	for k := range secs {
		if k > last {
			last = k
		}
	}
	for k := int64(0); k <= last; k++ {
		s := secs[k]
		if s == nil {
			s = &secondStats{}
		}
		p := summarize(s.lat)
		fmt.Fprintf(tw, "%d,%d,%d,%d,%d,%.2f,%.2f\n", k, start.Add(time.Duration(k)*time.Second).UnixMilli(),
			s.sent, s.acked, s.failed, p.P50, p.P99)
	}
	if err := tw.Flush(); err != nil {
		return err
	}

	steadyWindow := sendEnd.Sub(start) - *warmup
	if steadyWindow <= 0 {
		steadyWindow = sendEnd.Sub(start)
	}
	sum := produceSummary{
		Run: *run, Topic: *topic, Acks: *acks, TargetRate: *rate, SizeBytes: *size,
		Producers: *producers, MaxInflight: *maxInflight,
		DurationS: sendEnd.Sub(start).Seconds(), WarmupS: warmup.Seconds(),
		Attempted: attempted.Load(), Skipped: skipped.Load(),
		Acked: acked.Load(), Failed: failed.Load(), Unresolved: inflight.Load(),
		FailedByCode: failedBy,
		AckedPerSec:  float64(ackedSteady) / steadyWindow.Seconds(),
		MBPerSec:     float64(ackedSteady) * float64(*size) / steadyWindow.Seconds() / 1e6,
		Latency:      summarize(steadyLat),
		LatencyAll:   summarize(allLat),
		StartUnixMs:  start.UnixMilli(), EndUnixMs: time.Now().UnixMilli(),
	}
	fmt.Fprintf(os.Stderr, "done: acked=%d failed=%d skipped=%d  %.0f rec/s  p50=%.1fms p99=%.1fms\n",
		sum.Acked, sum.Failed, sum.Skipped, sum.AckedPerSec, sum.Latency.P50, sum.Latency.P99)
	return writeJSON(filepath.Join(*out, "summary.json"), sum)
}
