// Command tierlog-controller runs one node of the Raft-based TierLog controller.
package main

import (
	"fmt"
	"os"
	"path/filepath"

	"tierlog/internal/config"
	"tierlog/internal/metrics"
	"tierlog/internal/node"
)

func main() {
	cfg, err := config.ParseController(os.Args[1:])
	if err != nil {
		fmt.Fprintln(os.Stderr, "config:", err)
		os.Exit(2)
	}
	base, err := node.Start(cfg.Common, filepath.Join(cfg.DataDir, "failpoints"), nil, "role", "controller", "node_id", cfg.NodeID)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	_ = metrics.NewController(base.Registry)
	base.Log.Info("controller started", "listen_addr", cfg.ListenAddr, "raft_addr", cfg.RaftAddr,
		"peers", cfg.Peers, "session_timeout", cfg.SessionTimeout.String())

	ctx, stop := node.SignalContext()
	defer stop()
	<-ctx.Done()
	base.Log.Info("controller shutting down")
	_ = base.Admin.Close()
}
