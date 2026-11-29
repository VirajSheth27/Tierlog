// Command tierlog-broker runs a TierLog broker.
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
	cfg, err := config.ParseBroker(os.Args[1:])
	if err != nil {
		fmt.Fprintln(os.Stderr, "config:", err)
		os.Exit(2)
	}
	base, err := node.Start(cfg.Common, filepath.Join(cfg.DataDir, "failpoints"), nil, "role", "broker", "node_id", cfg.ID)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	_ = metrics.NewBroker(base.Registry)
	base.Log.Info("broker started", "listen_addr", cfg.ListenAddr, "data_dir", cfg.DataDir,
		"controllers", cfg.ControllerAddrs, "segment_bytes", cfg.SegmentBytes,
		"session_timeout", cfg.SessionTimeout.String(), "local_retention", cfg.LocalRetention.String())

	ctx, stop := node.SignalContext()
	defer stop()
	<-ctx.Done()
	base.Log.Info("broker shutting down")
	_ = base.Admin.Close()
}
