// Package logging builds structured JSON loggers on top of log/slog.
package logging

import (
	"io"
	"log/slog"
	"os"
	"strings"
)

// ParseLevel converts "debug", "info", "warn" or "error" to a slog level.
// Unknown values fall back to info.
func ParseLevel(s string) slog.Level {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "debug":
		return slog.LevelDebug
	case "warn", "warning":
		return slog.LevelWarn
	case "error":
		return slog.LevelError
	default:
		return slog.LevelInfo
	}
}

// New returns a JSON logger writing to w (stderr when nil). attrs are attached
// to every record, e.g. "node_id", 1, "role", "broker".
func New(w io.Writer, level string, attrs ...any) *slog.Logger {
	if w == nil {
		w = os.Stderr
	}
	h := slog.NewJSONHandler(w, &slog.HandlerOptions{Level: ParseLevel(level)})
	return slog.New(h).With(attrs...)
}

// Discard returns a logger that drops everything (useful in tests).
func Discard() *slog.Logger {
	return slog.New(slog.DiscardHandler)
}
