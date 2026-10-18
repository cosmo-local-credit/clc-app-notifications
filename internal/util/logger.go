package util

import (
	"log/slog"
	"os"
)

// NewLogger builds the process logger. DEV uses text. LOG_FORMAT=json uses JSON.
func NewLogger() *slog.Logger {
	level := slog.LevelInfo
	if os.Getenv("DEBUG") != "" || os.Getenv("DEV") != "" {
		level = slog.LevelDebug
	}
	opts := &slog.HandlerOptions{Level: level}
	var handler slog.Handler
	if os.Getenv("DEV") != "" && os.Getenv("LOG_FORMAT") != "json" {
		handler = slog.NewTextHandler(os.Stderr, opts)
	} else {
		handler = slog.NewJSONHandler(os.Stderr, opts)
	}
	return slog.New(handler).With(slog.String("component", "clc-notifications"))
}
