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
  version     print the version
  help        show this help

More commands (topic, produce, consume, group, failpoint) arrive in later milestones.
`

var version = "dev"

func main() {
	if len(os.Args) < 2 {
		fmt.Print(usage)
		os.Exit(2)
	}
	switch os.Args[1] {
	case "version":
		fmt.Println("tierlog", version)
	case "help", "-h", "--help":
		fmt.Print(usage)
	default:
		fmt.Fprintf(os.Stderr, "unknown command %q\n\n%s", os.Args[1], usage)
		os.Exit(2)
	}
}
