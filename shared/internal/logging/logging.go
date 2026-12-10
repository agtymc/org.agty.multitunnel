// Package logging configures the console and file journals of MultiTunnel processes.
package logging

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"time"
)

type Config struct {
	Level      string `json:"level"`
	File       string `json:"file"`
	MaxSizeMiB int    `json:"max_size_mib"`
	MaxBackups *int   `json:"max_backups"`
	MaxAgeDays int    `json:"max_age_days"`
}

const (
	defaultSizeMiB = 20
	defaultBackups = 5
	defaultAgeDays = 7
)

type Settings struct {
	Component  string
	Level      slog.Level
	Path       string
	MaxBytes   int64
	MaxBackups int
	MaxAge     time.Duration
}

func (cfg Config) Resolve(base, component string) (Settings, error) {
	settings := Settings{Component: component, Path: cfg.File}
	switch strings.ToLower(cfg.Level) {
	case "", "info":
		settings.Level = slog.LevelInfo
	case "debug":
		settings.Level = slog.LevelDebug
	case "warn":
		settings.Level = slog.LevelWarn
	case "error":
		settings.Level = slog.LevelError
	default:
		return Settings{}, fmt.Errorf("logging.level must be debug, info, warn or error")
	}
	if cfg.MaxSizeMiB < 0 || uint64(cfg.MaxSizeMiB) > (1<<63-1)>>20 {
		return Settings{}, fmt.Errorf("logging.max_size_mib is out of range")
	}
	size := cfg.MaxSizeMiB
	if size == 0 {
		size = defaultSizeMiB
	}
	settings.MaxBytes = int64(size) << 20
	settings.MaxBackups = defaultBackups
	if cfg.MaxBackups != nil {
		if *cfg.MaxBackups < 0 {
			return Settings{}, fmt.Errorf("logging.max_backups must be nonnegative")
		}
		settings.MaxBackups = *cfg.MaxBackups
	}
	const day = 24 * time.Hour
	if cfg.MaxAgeDays < 0 || uint64(cfg.MaxAgeDays) > uint64((1<<63-1)/day) {
		return Settings{}, fmt.Errorf("logging.max_age_days is out of range")
	}
	age := cfg.MaxAgeDays
	if age == 0 {
		age = defaultAgeDays
	}
	settings.MaxAge = time.Duration(age) * day
	if settings.Path == "" {
		settings.Path = filepath.Join("logs", component+".log")
	}
	if !filepath.IsAbs(settings.Path) {
		settings.Path = filepath.Join(base, settings.Path)
	}
	return settings, nil
}

// Run configures the journal for a process and closes it after the process exits.
func Run(settings Settings, process func() error) int {
	logger, file, err := open(settings, os.Stderr)
	slog.SetDefault(logger)
	if file != nil {
		defer file.Close()
	}
	if err != nil {
		logger.Error("open log file", "error", err)
	}
	if err := process(); err != nil {
		logger.Error("process stopped", "error", err)
		return 1
	}
	return 0
}

func open(settings Settings, console io.Writer) (*slog.Logger, io.Closer, error) {
	options := &slog.HandlerOptions{Level: settings.Level, ReplaceAttr: normalizeAttr}
	handlers := fanout{slog.NewTextHandler(console, options)}
	file, err := openFile(settings, console)
	if err != nil {
		return slog.New(handlers).With("component", settings.Component), nil, err
	}
	handlers = append(handlers, slog.NewJSONHandler(file, options))
	return slog.New(handlers).With("component", settings.Component), file, nil
}

func normalizeAttr(_ []string, attr slog.Attr) slog.Attr {
	switch strings.ToLower(attr.Key) {
	case "token", "password", "private_key", "authorization", "proxy-authorization", "proxy_authorization":
		return slog.Attr{}
	case slog.TimeKey:
		if attr.Value.Kind() == slog.KindTime {
			return slog.Time(slog.TimeKey, attr.Value.Time().UTC())
		}
	}
	return attr
}

type fanout []slog.Handler

func (handlers fanout) Enabled(ctx context.Context, level slog.Level) bool {
	for _, handler := range handlers {
		if handler.Enabled(ctx, level) {
			return true
		}
	}
	return false
}

func (handlers fanout) Handle(ctx context.Context, record slog.Record) error {
	var first error
	for _, handler := range handlers {
		if handler.Enabled(ctx, record.Level) {
			if err := handler.Handle(ctx, record.Clone()); err != nil && first == nil {
				first = err
			}
		}
	}
	return first
}

func (handlers fanout) WithAttrs(attrs []slog.Attr) slog.Handler {
	updated := make(fanout, len(handlers))
	for i, handler := range handlers {
		updated[i] = handler.WithAttrs(append([]slog.Attr(nil), attrs...))
	}
	return updated
}

func (handlers fanout) WithGroup(name string) slog.Handler {
	updated := make(fanout, len(handlers))
	for i, handler := range handlers {
		updated[i] = handler.WithGroup(name)
	}
	return updated
}
