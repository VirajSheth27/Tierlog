// Command tierlog-bench is TierLog's experiment toolkit:
//
//	tierlog-bench produce   open-loop load generator; logs every acknowledged record
//	tierlog-bench verify    loss checker: reads every partition back and compares with the ack logs
//	tierlog-bench read      read-latency test for local vs. tiered (object storage) data
//	tierlog-bench state     prints partition leaders/ISR, or waits for a leader change / full ISR
//
// Every record value starts with "<run>:<seq>|", so the loss checker can map
// each record read back to the exact send that produced it.
package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"
)

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	var err error
	switch os.Args[1] {
	case "produce":
		err = runProduce(ctx, os.Args[2:])
	case "verify":
		err = runVerify(ctx, os.Args[2:])
	case "read":
		err = runRead(ctx, os.Args[2:])
	case "state":
		err = runState(ctx, os.Args[2:])
	case "-h", "--help", "help":
		usage()
		return
	default:
		usage()
		os.Exit(2)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, `usage: tierlog-bench <command> [flags]

commands:
  produce   open-loop load generator (writes summary.json, timeseries.csv, acked.csv)
  verify    loss checker: compares acked.csv files with what the cluster returns
  read      read latency for local vs. tiered data
  state     partition leaders / ISR; can wait for a leader change or a full ISR

run "tierlog-bench <command> -h" for flags. Bootstrap defaults to $TIERLOG_BOOTSTRAP.`)
}

func defaultBootstrap() string {
	if v := os.Getenv("TIERLOG_BOOTSTRAP"); v != "" {
		return v
	}
	return "localhost:19092"
}
