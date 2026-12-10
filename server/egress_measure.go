package main

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"sync"
	"time"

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

func (pool *egressPool) reportStats() {
	type snapshot struct {
		id    string
		rate  float64
		stats egressStats
	}
	pool.mu.Lock()
	snapshots := make([]snapshot, 0, len(pool.proxies)+1)
	snapshots = append(snapshots, snapshot{stats: pool.directStats})
	for _, state := range pool.proxies {
		snapshots = append(snapshots, snapshot{id: state.config.ID, rate: state.bytesPerSecond, stats: state.stats})
	}
	pool.mu.Unlock()
	for _, current := range snapshots {
		stats := current.stats
		if stats.connections == 0 && stats.failures == 0 {
			continue
		}
		slog.Info("egress metrics", "proxy_id", current.id, "direct", current.id == "", "active_streams", stats.active,
			"connections", stats.connections, "errors", stats.failures, "auth_errors", stats.authFailures,
			"destination_errors", stats.destinationFailures, "fallback_attempts", stats.fallbackAttempts,
			"bytes", stats.bytes, "bytes_per_second", current.rate, "last_connect_ms", stats.lastConnect.Milliseconds())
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
