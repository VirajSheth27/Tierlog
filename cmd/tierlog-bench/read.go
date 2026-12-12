package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"math/rand"
	"os"
	"time"

	"tierlog/client/consumer"
	pb "tierlog/gen/tierlog/v1"
	"tierlog/internal/config"
)

type readResult struct {
	Topic            string      `json:"topic"`
	Partition        int32       `json:"partition"`
	From             string      `json:"from"` // remote or local
	RecordsPerTrial  int         `json:"records_per_trial"`
	Trials           int         `json:"trials"`
	Seed             int64       `json:"seed"`
	LogStartOffset   int64       `json:"log_start_offset"`
	LocalStartOffset int64       `json:"local_start_offset"`
	HighWatermark    int64       `json:"high_watermark"`
	FirstRecord      Percentiles `json:"time_to_first_record"`
	FullRead         Percentiles `json:"time_to_read_all"`
	MBPerSec         float64     `json:"mean_mb_per_s"`
	Errors           int         `json:"errors"`
}

func runRead(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("read", flag.ContinueOnError)
	boot := fs.String("bootstrap", defaultBootstrap(), "comma-separated broker addresses")
	topic := fs.String("topic", "", "topic (required)")
	partition := fs.Int("partition", 0, "partition to read")
	from := fs.String("from", "remote", "remote = offsets only in object storage; local = offsets still on the leader's disk")
	count := fs.Int("count", 1000, "records to read per trial")
	trials := fs.Int("trials", 30, "number of reads, each from a different random offset")
	seed := fs.Int64("seed", 1, "random seed (same seed = same offsets, i.e. a warm-cache rerun)")
	out := fs.String("out", "", "write the result as JSON to this file")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *topic == "" {
		return errors.New("--topic is required")
	}
	c, err := consumer.New(ctx, consumer.Config{
		Bootstrap: config.SplitList(*boot), AutoOffsetReset: consumer.ResetNone, MaxWait: 100 * time.Millisecond,
	})
	if err != nil {
		return err
	}
	defer c.Close()
	tp := consumer.TopicPartition{Topic: *topic, Partition: int32(*partition)}
	resp, err := c.ListOffsets(ctx, tp, pb.OffsetSpec_LATEST, 0)
	if err != nil {
		return err
	}
	res := readResult{Topic: *topic, Partition: tp.Partition, From: *from, RecordsPerTrial: *count, Trials: *trials,
		Seed: *seed, LogStartOffset: resp.LogStartOffset, LocalStartOffset: resp.LocalStartOffset, HighWatermark: resp.HighWatermark}

	lo, hi := resp.LocalStartOffset, resp.HighWatermark
	if *from == "remote" {
		lo, hi = resp.LogStartOffset, resp.LocalStartOffset
	} else if *from != "local" {
		return errors.New("--from must be remote or local")
	}
	span := hi - lo - int64(*count)
	if span <= 0 {
		return fmt.Errorf("not enough %s data: offsets [%d,%d) hold fewer than %d records (log start %d, local start %d, hw %d)",
			*from, lo, hi, *count, resp.LogStartOffset, resp.LocalStartOffset, resp.HighWatermark)
	}
	c.Assign(tp)
	rng := rand.New(rand.NewSource(*seed))
	var first, full []int64
	var bytesRead int64
	var readTime time.Duration
	for i := 0; i < *trials; i++ {
		startOff := lo + rng.Int63n(span)
		c.Seek(tp, startOff)
		t0 := time.Now()
		got := 0
		var firstAt time.Duration
		tctx, cancel := context.WithTimeout(ctx, 60*time.Second)
		for got < *count {
			recs, err := c.Poll(tctx)
			if err != nil {
				res.Errors++
				break
			}
			if got == 0 && len(recs) > 0 {
				firstAt = time.Since(t0)
			}
			for _, r := range recs {
				bytesRead += int64(len(r.Value))
			}
			got += len(recs)
		}
		cancel()
		el := time.Since(t0)
		readTime += el
		first = append(first, firstAt.Microseconds())
		full = append(full, el.Microseconds())
		fmt.Fprintf(os.Stderr, "  trial %2d: offset %d  first record %6.1fms  %d records in %7.1fms\n",
			i+1, startOff, float64(firstAt.Microseconds())/1000, got, float64(el.Microseconds())/1000)
	}
	res.FirstRecord = summarize(first)
	res.FullRead = summarize(full)
	if readTime > 0 {
		res.MBPerSec = float64(bytesRead) / readTime.Seconds() / 1e6
	}
	fmt.Printf("%s reads: first record p50=%.1fms p99=%.1fms; %d records p50=%.1fms p99=%.1fms; %.1f MB/s\n",
		*from, res.FirstRecord.P50, res.FirstRecord.P99, *count, res.FullRead.P50, res.FullRead.P99, res.MBPerSec)
	if *out != "" {
		return writeJSON(*out, res)
	}
	return nil
}
