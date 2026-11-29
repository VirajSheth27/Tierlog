// Package admin runs the per-node HTTP endpoint that exposes Prometheus
// metrics, a health check and the failpoint API.
package admin

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"tierlog/internal/failpoint"
)

// Server is a running admin HTTP server.
type Server struct {
	srv *http.Server
	ln  net.Listener
}

// Options configures the admin server.
type Options struct {
	Addr       string
	Registry   *prometheus.Registry
	Failpoints *failpoint.Registry
	// Health returns nil when the node is healthy. Optional.
	Health func() error
	Logger *slog.Logger
}

// Start listens on opts.Addr and serves:
//
//	GET /metrics      Prometheus metrics
//	GET /healthz      200 "ok" or 503 with the error
//	    /failpoints   see failpoint.Registry.Handler
func Start(opts Options) (*Server, error) {
	mux := http.NewServeMux()
	if opts.Registry != nil {
		mux.Handle("GET /metrics", promhttp.HandlerFor(opts.Registry, promhttp.HandlerOpts{}))
	}
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		if opts.Health != nil {
			if err := opts.Health(); err != nil {
				http.Error(w, err.Error(), http.StatusServiceUnavailable)
				return
			}
		}
		_, _ = w.Write([]byte("ok\n"))
	})
	if opts.Failpoints != nil {
		fh := opts.Failpoints.Handler()
		mux.Handle("/failpoints", fh)
		mux.Handle("/failpoints/", fh)
	}
	ln, err := net.Listen("tcp", opts.Addr)
	if err != nil {
		return nil, err
	}
	s := &Server{
		srv: &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second},
		ln:  ln,
	}
	go func() {
		if err := s.srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) && opts.Logger != nil {
			opts.Logger.Error("admin server stopped", "err", err)
		}
	}()
	return s, nil
}

// Addr returns the bound address (useful with ":0").
func (s *Server) Addr() string { return s.ln.Addr().String() }

// Close shuts the server down.
func (s *Server) Close() error {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	return s.srv.Shutdown(ctx)
}
