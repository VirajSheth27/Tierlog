package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"time"

	"tierlog/client"
	pb "tierlog/gen/tierlog/v1"
	"tierlog/internal/config"
)

type partState struct {
	Partition   int32   `json:"partition"`
	Leader      int32   `json:"leader"`
	LeaderEpoch int32   `json:"leader_epoch"`
	Replicas    []int32 `json:"replicas"`
	Isr         []int32 `json:"isr"`
}

// runState prints partition state, or waits for a condition:
//
//	--field leader                       print the leader id of --partition
//	--wait-leader-not N                  block until --partition has a leader other than N (prints ms waited)
//	--wait-isr K                         block until every partition (or --partition) has an ISR of size >= K
//	--wait-in-isr B                      block until broker B is in the ISR of every partition
//	--wait-not-in-isr B                  block until broker B has left the ISR of every partition
func runState(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("state", flag.ContinueOnError)
	boot := fs.String("bootstrap", defaultBootstrap(), "comma-separated broker addresses")
	topic := fs.String("topic", "", "topic (required)")
	partition := fs.Int("partition", -1, "partition (-1 = all)")
	field := fs.String("field", "", "print only this field of --partition: leader | epoch | isr-size")
	waitLeaderNot := fs.Int("wait-leader-not", -2, "wait until the leader is a live broker other than this id")
	waitISR := fs.Int("wait-isr", 0, "wait until ISR size >= this")
	waitInISR := fs.Int("wait-in-isr", -1, "wait until this broker id is in the ISR")
	waitNotInISR := fs.Int("wait-not-in-isr", -1, "wait until this broker id has left the ISR of every partition")
	timeout := fs.Duration("timeout", 2*time.Minute, "give up waiting after this long")
	poll := fs.Duration("poll", 100*time.Millisecond, "metadata poll interval while waiting")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *topic == "" {
		return errors.New("--topic is required")
	}
	pool := client.NewPool()
	defer pool.Close()
	meta := client.NewMetadata(pool, config.SplitList(*boot))

	get := func() ([]partState, error) {
		rctx, cancel := context.WithTimeout(ctx, 3*time.Second)
		defer cancel()
		if err := meta.Refresh(rctx); err != nil {
			return nil, err
		}
		var out []partState
		for _, p := range meta.Partitions(*topic) {
			if *partition >= 0 && p.Partition != int32(*partition) {
				continue
			}
			out = append(out, toState(p))
		}
		if len(out) == 0 {
			return nil, fmt.Errorf("topic %q partition %d not found", *topic, *partition)
		}
		return out, nil
	}

	waiting := *waitLeaderNot != -2 || *waitISR > 0 || *waitInISR >= 0 || *waitNotInISR >= 0
	if !waiting {
		st, err := get()
		if err != nil {
			return err
		}
		switch *field {
		case "":
			b, _ := json.MarshalIndent(st, "", "  ")
			fmt.Println(string(b))
		case "leader":
			fmt.Println(st[0].Leader)
		case "epoch":
			fmt.Println(st[0].LeaderEpoch)
		case "isr-size":
			fmt.Println(len(st[0].Isr))
		default:
			return fmt.Errorf("unknown --field %q", *field)
		}
		return nil
	}

	start := time.Now()
	deadline := start.Add(*timeout)
	for {
		st, err := get()
		if err == nil && satisfied(st, *waitLeaderNot, *waitISR, *waitInISR, *waitNotInISR) {
			fmt.Println(time.Since(start).Milliseconds())
			if *waitLeaderNot != -2 {
				fmt.Fprintf(os.Stderr, "new leader %d (epoch %d)\n", st[0].Leader, st[0].LeaderEpoch)
			}
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("timed out after %s waiting (last state: %+v, err: %v)", *timeout, st, err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(*poll):
		}
	}
}

func satisfied(st []partState, leaderNot, isrSize, inISR, notInISR int) bool {
	for _, p := range st {
		if leaderNot != -2 && (p.Leader < 0 || p.Leader == int32(leaderNot)) {
			return false
		}
		if isrSize > 0 && len(p.Isr) < isrSize {
			return false
		}
		if inISR >= 0 && !contains(p.Isr, int32(inISR)) {
			return false
		}
		if notInISR >= 0 && contains(p.Isr, int32(notInISR)) {
			return false
		}
	}
	return true
}

func contains(v []int32, x int32) bool {
	for _, y := range v {
		if y == x {
			return true
		}
	}
	return false
}

func toState(p *pb.PartitionState) partState {
	return partState{Partition: p.Partition, Leader: p.Leader, LeaderEpoch: p.LeaderEpoch,
		Replicas: p.Replicas, Isr: p.Isr}
}
