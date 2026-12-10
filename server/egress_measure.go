package main

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"sync"
	"time"

	"org.agty.multitunnel/internal/diagnostics"
	"org.agty.multitunnel/internal/tunnel"
)

type egressStats struct {
	active              int
	connections         uint64
	failures            uint64
	authFailures        uint64
	destinationFailures uint64
	fallbackAttempts    uint64
	bytes               int64
	lastConnect         time.Duration
}

func (pool *egressPool) statsLocked(id string) *egressStats {
	if id == "" {
		return &pool.directStats
	}
	return &pool.proxies[pool.proxyIndex[id]].stats
}

func (pool *egressPool) recordAttempt(id string, elapsed time.Duration, err error, fallback bool) {
	pool.mu.Lock()
	defer pool.mu.Unlock()
	stats := pool.statsLocked(id)
	stats.lastConnect = elapsed
	if fallback {
		stats.fallbackAttempts++
	}
	if err != nil {
		stats.failures++
		if errors.Is(err, tunnel.ErrProxyAuth) {
			stats.authFailures++
		}
		if errors.Is(err, tunnel.ErrProxyDestination) {
			stats.destinationFailures++
		}
		return
	}
	stats.active++
	stats.connections++
}

func (pool *egressPool) report(ctx context.Context) {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			pool.reportStats()
		}
	}
}

func (pool *egressPool) diagnostics() []diagnostics.EgressState {
	pool.mu.Lock()
	defer pool.mu.Unlock()
	snapshots := make([]diagnostics.EgressState, 0, len(pool.proxies)+1)
	snapshots = append(snapshots, describeEgress("", 0, pool.directStats))
	for _, state := range pool.proxies {
		snapshots = append(snapshots, describeEgress(state.config.ID, state.bytesPerSecond, state.stats))
	}
	return snapshots
}

func describeEgress(id string, rate float64, stats egressStats) diagnostics.EgressState {
	return diagnostics.EgressState{ProxyID: id, Direct: id == "", ActiveStreams: stats.active, Connections: stats.connections,
		Errors: stats.failures, AuthErrors: stats.authFailures, DestinationErrors: stats.destinationFailures,
		FallbackAttempts: stats.fallbackAttempts, Bytes: stats.bytes, BytesPerSecond: rate, LastConnectMS: stats.lastConnect.Milliseconds()}
}

func (pool *egressPool) reportStats() {
	for _, current := range pool.diagnostics() {
		if current.Connections == 0 && current.Errors == 0 {
			continue
		}
		slog.Info("egress metrics", "proxy_id", current.ProxyID, "direct", current.Direct, "active_streams", current.ActiveStreams,
			"connections", current.Connections, "errors", current.Errors, "auth_errors", current.AuthErrors,
			"destination_errors", current.DestinationErrors, "fallback_attempts", current.FallbackAttempts,
			"bytes", current.Bytes, "bytes_per_second", current.BytesPerSecond, "last_connect_ms", current.LastConnectMS)
	}
}

type measuredEgress struct {
	net.Conn
	pool    *egressPool
	proxyID string
	mu      sync.Mutex
	start   time.Time
	bytes   int64
	closed  bool
	once    sync.Once
}

func (conn *measuredEgress) Read(data []byte) (int, error) {
	started := time.Now()
	n, err := conn.Conn.Read(data)
	conn.observe(n, started)
	return n, err
}

func (conn *measuredEgress) Write(data []byte) (int, error) {
	started := time.Now()
	n, err := conn.Conn.Write(data)
	conn.observe(n, started)
	return n, err
}

func (conn *measuredEgress) observe(size int, started time.Time) {
	if size == 0 {
		return
	}
	conn.pool.mu.Lock()
	conn.pool.statsLocked(conn.proxyID).bytes += int64(size)
	conn.pool.mu.Unlock()
	if conn.proxyID == "" {
		return
	}
	conn.mu.Lock()
	defer conn.mu.Unlock()
	if conn.start.IsZero() {
		conn.start = started
	}
	conn.bytes += int64(size)
	elapsed := time.Since(conn.start)
	if conn.closed || (conn.bytes >= 64*1024 && elapsed >= 250*time.Millisecond) {
		conn.pool.recordTransfer(conn.proxyID, conn.bytes, elapsed)
		conn.start, conn.bytes = time.Time{}, 0
	}
}

func (conn *measuredEgress) CloseWrite() error {
	if half, ok := conn.Conn.(interface{ CloseWrite() error }); ok {
		return half.CloseWrite()
	}
	return conn.Close()
}

func (conn *measuredEgress) Close() error {
	err := conn.Conn.Close()
	conn.once.Do(func() {
		conn.pool.mu.Lock()
		conn.pool.statsLocked(conn.proxyID).active--
		conn.pool.mu.Unlock()
	})
	conn.mu.Lock()
	defer conn.mu.Unlock()
	conn.closed = true
	if conn.bytes > 0 {
		conn.pool.recordTransfer(conn.proxyID, conn.bytes, time.Since(conn.start))
		conn.start, conn.bytes = time.Time{}, 0
	}
	return err
}
