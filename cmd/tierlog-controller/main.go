// Command tierlog-controller runs one node of the Raft-based TierLog controller.
package main

import (
	"fmt"
	"os"
	"path/filepath"

	"tierlog/internal/config"
	"tierlog/internal/controller"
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
	c, err := controller.New(controller.Options{
		Config:     cfg,
		Logger:     base.Log,
		Metrics:    metrics.NewController(base.Registry),
		Failpoints: base.Failpoints,
	})
	if err != nil {
		base.Log.Error("controller start failed", "err", err)
		os.Exit(1)
	}

	ctx, stop := node.SignalContext()
	defer stop()
	<-ctx.Done()
	base.Log.Info("controller shutting down")
	c.Stop()
	_ = base.Admin.Close()
}
