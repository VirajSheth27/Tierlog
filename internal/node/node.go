// Package node holds start-up plumbing shared by the broker and controller
// binaries: logging, metrics registry, failpoints and the admin server.
package node

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"

	"github.com/prometheus/client_golang/prometheus"

	"tierlog/internal/admin"
	"tierlog/internal/config"
	"tierlog/internal/failpoint"
	"tierlog/internal/logging"
	"tierlog/internal/metrics"
)

// Base is the shared runtime of a node.
type Base struct {
	Log        *slog.Logger
	Registry   *prometheus.Registry
	Failpoints *failpoint.Registry
	Admin      *admin.Server

	health atomic.Pointer[func() error]
}

// SetHealth installs the node's health check, served on /healthz. Until it is
// set, /healthz reports "starting".
func (b *Base) SetHealth(fn func() error) { b.health.Store(&fn) }

// Start sets up logging, metrics, failpoints and the admin HTTP server.
// stateDir holds crash-once failpoint markers. Call SetHealth once the node is running.
func Start(c config.Common, stateDir string, logAttrs ...any) (*Base, error) {
	log := logging.New(os.Stderr, c.LogLevel, logAttrs...)
	reg := metrics.NewRegistry()
	fp := failpoint.Default
	fp.StateDir = stateDir
	fp.Logger = log
	if c.Failpoints != "" {
		if err := fp.EnableList(c.Failpoints); err != nil {
			return nil, fmt.Errorf("failpoints: %w", err)
		}
		log.Warn("failpoints armed at start", "failpoints", c.Failpoints)
	}
	b := &Base{Log: log, Registry: reg, Failpoints: fp}
	health := func() error {
		fn := b.health.Load()
		if fn == nil {
			return errors.New("starting")
		}
		return (*fn)()
	}
	srv, err := admin.Start(admin.Options{Addr: c.AdminAddr, Registry: reg, Failpoints: fp, Health: health, Logger: log})
	if err != nil {
		return nil, fmt.Errorf("admin server: %w", err)
	}
	log.Info("admin server listening", "addr", srv.Addr())
	b.Admin = srv
	return b, nil
}

// SignalContext returns a context cancelled on SIGINT or SIGTERM.
func SignalContext() (context.Context, context.CancelFunc) {
	return signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
}
