// Command tierlog-broker runs a TierLog broker.
package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"tierlog/internal/broker"
	"tierlog/internal/config"
	"tierlog/internal/metrics"
	"tierlog/internal/node"
	"tierlog/internal/objstore"
)

func main() {
	cfg, err := config.ParseBroker(os.Args[1:])
	if err != nil {
		fmt.Fprintln(os.Stderr, "config:", err)
		os.Exit(2)
	}
	base, err := node.Start(cfg.Common, filepath.Join(cfg.DataDir, "failpoints"), "role", "broker", "node_id", cfg.ID)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	var store objstore.Store
	if cfg.S3.Enabled && !cfg.Standalone {
		s3, err := objstore.Connect(context.Background(), cfg.S3, 2*time.Minute)
		if err != nil {
			base.Log.Error("object storage unavailable", "err", err)
			os.Exit(1)
		}
		store = s3
		base.Log.Info("tiered storage enabled", "endpoint", cfg.S3.Endpoint, "bucket", cfg.S3.Bucket)
	}
	b, err := broker.New(cfg, broker.Deps{
		Logger:     base.Log,
		Metrics:    metrics.NewBroker(base.Registry),
		Failpoints: base.Failpoints,
		Store:      store,
	})
	if err != nil {
		base.Log.Error("broker init failed", "err", err)
		os.Exit(1)
	}
	if err := b.Start(); err != nil {
		base.Log.Error("broker start failed", "err", err)
		os.Exit(1)
	}
	base.SetHealth(b.Healthy)
	base.Log.Info("broker started", "addr", b.Addr(), "data_dir", cfg.DataDir,
		"controllers", cfg.ControllerAddrs, "segment_bytes", cfg.SegmentBytes,
		"session_timeout", cfg.SessionTimeout.String(), "local_retention", cfg.LocalRetention.String())

	ctx, stop := node.SignalContext()
	defer stop()
	<-ctx.Done()
	base.Log.Info("broker shutting down")
	b.Stop()
	_ = base.Admin.Close()
}
