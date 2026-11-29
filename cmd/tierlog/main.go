// Command tierlog is the TierLog command-line tool.
package main

import (
	"fmt"
	"os"
)

const usage = `tierlog: command-line tool for a TierLog cluster

Usage:
  tierlog <command> [flags]

Commands:
  topic create <name>     create a topic (--partitions, --rf, --min-isr, --retention)
  topic describe [name]   show leader, epoch, ISR, high watermark and offset ranges
  controller status       show each controller node's Raft state and the leader
  produce                 send records (stdin lines, or --count generated records)
  consume                 read records from a topic
  version                 print the version

Run "tierlog <command> -h" for the flags of a command.
Broker addresses come from --bootstrap or the TIERLOG_BOOTSTRAP environment variable
(default localhost:9092).
`

var version = "dev"

func main() {
	if len(os.Args) < 2 {
		fmt.Fprint(os.Stderr, usage)
		os.Exit(2)
	}
	var err error
	args := os.Args[2:]
	switch os.Args[1] {
	case "topic":
		err = runTopic(args)
	case "produce":
		err = runProduce(args)
	case "consume":
		err = runConsume(args)
	case "controller":
		err = runController(args)
	case "version":
		fmt.Println("tierlog", version)
	case "help", "-h", "--help":
		fmt.Print(usage)
	default:
		fmt.Fprintf(os.Stderr, "unknown command %q\n\n%s", os.Args[1], usage)
		os.Exit(2)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}
