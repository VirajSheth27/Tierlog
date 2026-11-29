// Command tierlog-controller runs one node of the Raft-based TierLog controller.
package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"tierlog/internal/config"
	"tierlog/internal/controller"
	"tierlog/internal/metrics"
	"tierlog/internal/node"
	"tierlog/internal/objstore"
)

func main() {
	cfg, err := config.ParseController(os.Args[1:])
	if err != nil {
		fmt.Fprintln(os.Stderr, "config:", err)
		os.Exit(2)
	}
	base, err := node.Start(cfg.Common, filepath.Join(cfg.DataDir, "failpoints"), "role", "controller", "node_id", cfg.NodeID)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	var store objstore.Store
	if cfg.S3.Enabled {
		s3, err := objstore.Connect(context.Background(), cfg.S3, 2*time.Minute)
		if err != nil {
			base.Log.Error("object storage unavailable", "err", err)
			os.Exit(1)
		}
		store = s3
	}
	c, err := controller.New(controller.Options{
		Config:     cfg,
		Logger:     base.Log,
		Metrics:    metrics.NewController(base.Registry),
		Failpoints: base.Failpoints,
		Store:      store,
	})
	if err != nil {
		base.Log.Error("controller start failed", "err", err)
		os.Exit(1)
	}
	base.SetHealth(c.Healthy)

	ctx, stop := node.SignalContext()
	defer stop()
	<-ctx.Done()
	base.Log.Info("controller shutting down")
	c.Stop()
	_ = base.Admin.Close()
}
