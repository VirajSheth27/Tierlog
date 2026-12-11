package main

import (
	"bytes"
	"context"
	"encoding/csv"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"time"

	"tierlog/client/consumer"
	pb "tierlog/gen/tierlog/v1"
	"tierlog/internal/config"
)

type ackKey struct {
	run string
	seq int64
}

type ackPos struct {
	partition int32
	offset    int64
}

type verifyResult struct {
	Topic           string           `json:"topic"`
	AckedFiles      []string         `json:"acked_files"`
	Runs            []string         `json:"runs"`
	Acked           int              `json:"acked"`
	FoundAcked      int              `json:"found_acked"`
	MissingAcked    int              `json:"missing_acked"`
	Duplicates      int              `json:"duplicate_records"`
	OffsetMismatch  int              `json:"acked_offset_mismatch"`
	UnackedPresent  int              `json:"unacked_but_present"` // failed/timed-out sends that did land: allowed
	ForeignRecords  int              `json:"records_from_other_runs"`
	RecordsRead     int64            `json:"records_read"`
	Partitions      map[string]int64 `json:"high_watermark_by_partition"`
	ReadSeconds     float64          `json:"read_seconds"`
	ExampleMissing  []string         `json:"example_missing,omitempty"`
	ExampleDup      []string         `json:"example_duplicates,omitempty"`
	ExampleMismatch []string         `json:"example_offset_mismatch,omitempty"`
	Pass            bool             `json:"pass"`
}

func runVerify(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("verify", flag.ContinueOnError)
	boot := fs.String("bootstrap", defaultBootstrap(), "comma-separated broker addresses")
	topic := fs.String("topic", "", "topic to read back (required)")
	ackedList := fs.String("acked", "", "comma-separated acked.csv files from produce runs (required)")
	out := fs.String("out", "", "write the result as JSON to this file")
	timeout := fs.Duration("timeout", 10*time.Minute, "give up reading after this long")
	allowDup := fs.Bool("allow-duplicates", true, "duplicates (retried sends) do not fail the check; missing acked records always do")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *topic == "" || *ackedList == "" {
		return errors.New("--topic and --acked are required")
	}

	res := verifyResult{Topic: *topic, Partitions: map[string]int64{}}
	acked := map[ackKey]ackPos{}
	runs := map[string]bool{}
	for _, path := range config.SplitList(*ackedList) {
		res.AckedFiles = append(res.AckedFiles, path)
		if err := loadAcked(path, acked, runs); err != nil {
			return fmt.Errorf("%s: %w", path, err)
		}
	}
	// Reverse index: which record must sit at each acknowledged position.
	atPos := make(map[ackPos]ackKey, len(acked))
	for k, p := range acked {
		atPos[p] = k
	}
	for r := range runs {
		res.Runs = append(res.Runs, r)
	}
	res.Acked = len(acked)
	fmt.Fprintf(os.Stderr, "loaded %d acknowledged records from %d run(s)\n", len(acked), len(runs))

	c, err := consumer.New(ctx, consumer.Config{
		Bootstrap:       config.SplitList(*boot),
		AutoOffsetReset: consumer.ResetEarliest,
		MaxWait:         200 * time.Millisecond,
	})
	if err != nil {
		return err
	}
	defer c.Close()
	tps, err := c.PartitionsFor(ctx, *topic)
	if err != nil {
		return err
	}
	c.Assign(tps...)

	// Read every partition from its earliest offset (possibly in object
	// storage) up to the high watermark seen now.
	target := map[consumer.TopicPartition]int64{}
	for _, tp := range tps {
		resp, err := c.ListOffsets(ctx, tp, pb.OffsetSpec_LATEST, 0)
		if err != nil {
			return fmt.Errorf("list offsets %s: %w", tp, err)
		}
		target[tp] = resp.HighWatermark
		res.Partitions[tp.String()] = resp.HighWatermark
		if err := c.SeekToBeginning(ctx, tp); err != nil {
			return fmt.Errorf("seek %s: %w", tp, err)
		}
	}

	seen := map[ackKey]int{}
	start := time.Now()
	readCtx, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()
	lastReport := time.Now()
	for {
		doneAll := true
		for _, tp := range tps {
			if pos, ok := c.Position(tp); !ok || pos < target[tp] {
				doneAll = false
				break
			}
		}
		if doneAll {
			break
		}
		recs, err := c.Poll(readCtx)
		if err != nil {
			if readCtx.Err() != nil {
				return fmt.Errorf("read timed out after %s (read %d records)", *timeout, res.RecordsRead)
			}
			return err
		}
		for _, r := range recs {
			if r.Offset >= target[consumer.TopicPartition{Topic: r.Topic, Partition: r.Partition}] {
				continue // written after we started; not part of this check
			}
			res.RecordsRead++
			k, ok := parseHeader(r.Value)
			if want, isAckedPos := atPos[ackPos{partition: r.Partition, offset: r.Offset}]; isAckedPos && (!ok || want != k) {
				// An acknowledged offset now holds a different record: the ack was not durable.
				res.OffsetMismatch++
				if len(res.ExampleMismatch) < 10 {
					res.ExampleMismatch = append(res.ExampleMismatch, fmt.Sprintf("p%d@%d acked for %s:%d but holds %q",
						r.Partition, r.Offset, want.run, want.seq, string(r.Value[:min(len(r.Value), 40)])))
				}
			}
			if !ok || !runs[k.run] {
				res.ForeignRecords++
				continue
			}
			seen[k]++
			if seen[k] == 2 {
				res.Duplicates++
				if len(res.ExampleDup) < 10 {
					res.ExampleDup = append(res.ExampleDup, fmt.Sprintf("%s:%d at %s@%d", k.run, k.seq, r.Topic, r.Offset))
				}
			} else if seen[k] > 2 {
				res.Duplicates++
			}
		}
		if time.Since(lastReport) > 5*time.Second {
			fmt.Fprintf(os.Stderr, "  read %d records...\n", res.RecordsRead)
			lastReport = time.Now()
		}
	}
	res.ReadSeconds = time.Since(start).Seconds()

	for k := range acked {
		if seen[k] > 0 {
			res.FoundAcked++
		} else {
			res.MissingAcked++
			if len(res.ExampleMissing) < 10 {
				p := acked[k]
				res.ExampleMissing = append(res.ExampleMissing, fmt.Sprintf("%s:%d (acked at p%d@%d)", k.run, k.seq, p.partition, p.offset))
			}
		}
	}
	for k := range seen {
		if _, ok := acked[k]; !ok {
			res.UnackedPresent++
		}
	}
	res.Pass = res.MissingAcked == 0 && res.OffsetMismatch == 0 && (*allowDup || res.Duplicates == 0)

	verdict := "PASS"
	if !res.Pass {
		verdict = "FAIL"
	}
	fmt.Printf("%s  acked=%d found=%d missing=%d duplicates=%d offset_mismatch=%d unacked_present=%d read=%d in %.1fs\n",
		verdict, res.Acked, res.FoundAcked, res.MissingAcked, res.Duplicates, res.OffsetMismatch,
		res.UnackedPresent, res.RecordsRead, res.ReadSeconds)
	if *out != "" {
		if err := writeJSON(*out, res); err != nil {
			return err
		}
	}
	if !res.Pass {
		os.Exit(3)
	}
	return nil
}

func loadAcked(path string, acked map[ackKey]ackPos, runs map[string]bool) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	r := csv.NewReader(f)
	r.ReuseRecord = true
	if _, err := r.Read(); err != nil { // header
		return err
	}
	for {
		row, err := r.Read()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		seq, err1 := strconv.ParseInt(row[1], 10, 64)
		part, err2 := strconv.ParseInt(row[2], 10, 32)
		off, err3 := strconv.ParseInt(row[3], 10, 64)
		if err1 != nil || err2 != nil || err3 != nil {
			return fmt.Errorf("bad row %v", row)
		}
		runs[row[0]] = true
		acked[ackKey{run: strings.Clone(row[0]), seq: seq}] = ackPos{partition: int32(part), offset: off}
	}
}

// parseHeader extracts "<run>:<seq>|" from the start of a value.
func parseHeader(v []byte) (ackKey, bool) {
	bar := bytes.IndexByte(v, '|')
	if bar < 0 || bar > 64 {
		return ackKey{}, false
	}
	colon := bytes.LastIndexByte(v[:bar], ':')
	if colon < 0 {
		return ackKey{}, false
	}
	seq, err := strconv.ParseInt(string(v[colon+1:bar]), 10, 64)
	if err != nil {
		return ackKey{}, false
	}
	return ackKey{run: string(v[:colon]), seq: seq}, true
}
