package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"

	"org.agty.multitunnel/internal/mux"
	"org.agty.multitunnel/internal/tunnel"
)

const (
	egressDirect = "direct"
	egressSOCKS5 = "socks5"

	selectFastest      = "fastest"
	selectAnyAvailable = "any_available"

	egressOpenTimeout  = 30 * time.Second
	egressFallbackTime = 5 * time.Second
	egressRetryDelay   = 10 * time.Second
	egressConcurrency  = 32
)

var errNoEgressProxy = errors.New("no available SOCKS5 egress proxy")

type directDialError struct{ cause error }

func (err *directDialError) Error() string { return err.cause.Error() }
func (err *directDialError) Unwrap() error { return err.cause }

type egressConfig struct {
	Mode                string        `json:"mode"`
	Proxies             []egressProxy `json:"proxies"`
	Selection           string        `json:"selection"`
	AllowDirectFallback *bool         `json:"allow_direct_fallback"`
}

func (pool *egressPool) openStream(ctx context.Context, target string) (net.Conn, error) {
	if _, _, err := tunnel.SplitAddress(target); err != nil {
		return nil, &mux.OpenError{Status: mux.OpenBadAddress}
	}
	result, err := pool.Open(ctx, target)
	if err == nil {
		slog.Info("stream egress opened", "proxy_id", result.ProxyID, "direct", result.ProxyID == "", "fallback", result.UsedFallback, "connect_ms", result.ConnectTime.Milliseconds())
		return result.Conn, nil
	}
	var dnsError *net.DNSError
	var socksReply *tunnel.SOCKSReplyError
	var directErr *directDialError
	if errors.As(err, &directErr) {
		err = directErr.cause
	}
	status := mux.OpenFailed
	switch {
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, syscall.ETIMEDOUT):
		status = mux.OpenTimeout
	case errors.Is(err, tunnel.ErrProxyConnection), errors.Is(err, tunnel.ErrProxyAuth):
		// A failed proxy connection gives no information about the destination.
	case errors.Is(err, syscall.ECONNREFUSED):
		status = mux.OpenRefused
	case errors.Is(err, syscall.ENETUNREACH):
		status = mux.OpenNetworkDown
	case errors.Is(err, syscall.EHOSTUNREACH), errors.As(err, &dnsError):
		status = mux.OpenHostDown
	case errors.As(err, &socksReply):
		switch raw := mux.OpenStatus(socksReply.Code); raw {
		case mux.OpenForbidden, mux.OpenNetworkDown, mux.OpenHostDown, mux.OpenRefused, mux.OpenTimeout, mux.OpenBadAddress:
			status = raw
		}
	}
	slog.Warn("stream egress failed", "status", status)
	return nil, &mux.OpenError{Status: status}
}

type egressProxy struct {
	ID       string `json:"id"`
	Address  string `json:"address"`
	Login    string `json:"login"`
	Password string `json:"password"`
}

type egressProxyState struct {
	config           egressProxy
	unavailableUntil time.Time
	measuredAt       time.Time
	bytesPerSecond   float64
	stats            egressStats
}

type egressPool struct {
	mode           string
	selection      string
	directFallback bool
	slots          chan struct{}
	dialProxy      func(context.Context, tunnel.Proxy, string) (net.Conn, error)
	dialDirect     func(context.Context, string, string) (net.Conn, error)

	mu                sync.Mutex
	proxies           []egressProxyState
	proxyIndex        map[string]int
	roundRobinCursor  int
	explorationCursor int
	streams           uint64
	directStats       egressStats
}

type egressConn struct {
	Conn         net.Conn
	ProxyID      string
	UsedFallback bool
	ConnectTime  time.Duration
}

func newEgressPool(cfg egressConfig) (*egressPool, error) {
	if cfg.Mode == "" {
		cfg.Mode = egressDirect
	}
	if cfg.Mode != egressDirect && cfg.Mode != egressSOCKS5 {
		return nil, fmt.Errorf("egress.mode must be direct or socks5")
	}
	if cfg.Selection == "" {
		cfg.Selection = selectFastest
	}
	if cfg.Selection != selectFastest && cfg.Selection != selectAnyAvailable {
		return nil, fmt.Errorf("egress.selection must be fastest or any_available")
	}
	if cfg.Mode == egressSOCKS5 && len(cfg.Proxies) == 0 {
		return nil, fmt.Errorf("egress.proxies must contain at least one proxy in socks5 mode")
	}
	var dialer net.Dialer
	pool := &egressPool{
		mode:           cfg.Mode,
		selection:      cfg.Selection,
		directFallback: cfg.AllowDirectFallback == nil || *cfg.AllowDirectFallback,
		slots:          make(chan struct{}, egressConcurrency),
		dialProxy:      tunnel.DialProxy,
		dialDirect:     dialer.DialContext,
		proxies:        make([]egressProxyState, 0, len(cfg.Proxies)),
		proxyIndex:     make(map[string]int, len(cfg.Proxies)),
	}
	for i, proxy := range cfg.Proxies {
		if strings.TrimSpace(proxy.ID) == "" {
			return nil, fmt.Errorf("egress.proxies[%d].id is required", i)
		}
		if _, exists := pool.proxyIndex[proxy.ID]; exists {
			return nil, fmt.Errorf("egress.proxies[%d].id must be unique", i)
		}
		if _, _, err := tunnel.SplitAddress(proxy.Address); err != nil {
			return nil, fmt.Errorf("egress.proxies[%d].address: %w", i, err)
		}
		if proxy.Password != "" && (proxy.Login == "" || len(proxy.Login) > 255 || len(proxy.Password) > 255) {
			return nil, fmt.Errorf("egress.proxies[%d]: SOCKS5 login and password must each contain 1–255 bytes", i)
		}
		pool.proxyIndex[proxy.ID] = len(pool.proxies)
		pool.proxies = append(pool.proxies, egressProxyState{config: proxy})
	}
	return pool, nil
}

// Open selects and connects an egress for a single stream. The caller owns the
// connection and retains it until the stream ends.
func (pool *egressPool) Open(ctx context.Context, target string) (egressConn, error) {
	if _, _, err := tunnel.SplitAddress(target); err != nil {
		return egressConn{}, fmt.Errorf("invalid destination: %w", err)
	}
	ctx, cancel := context.WithTimeout(ctx, egressOpenTimeout)
	defer cancel()
	select {
	case pool.slots <- struct{}{}:
		defer func() { <-pool.slots }()
	case <-ctx.Done():
		return egressConn{}, ctx.Err()
	}
	if err := ctx.Err(); err != nil {
		return egressConn{}, err
	}
	if pool.mode == egressDirect {
		return pool.openDirect(ctx, target, false)
	}
	deadline, _ := ctx.Deadline()
	if pool.directFallback {
		reserve := min(egressFallbackTime, time.Until(deadline)/3)
		deadline = deadline.Add(-max(reserve, 0))
	}
	result, err := pool.openProxy(ctx, target, deadline)
	if err == nil || !pool.directFallback {
		return result, err
	}
	if ctx.Err() != nil {
		return egressConn{}, ctx.Err()
	}
	result, directErr := pool.openDirect(ctx, target, true)
	if directErr != nil {
		return egressConn{}, errors.Join(err, fmt.Errorf("direct fallback: %w", directErr))
	}
	return result, nil
}

func (pool *egressPool) openDirect(ctx context.Context, target string, fallback bool) (egressConn, error) {
	started := time.Now()
	conn, err := pool.dialDirect(ctx, "tcp", target)
	elapsed := time.Since(started)
	pool.recordAttempt("", elapsed, err, fallback)
	if err != nil {
		return egressConn{}, &directDialError{cause: err}
	}
	return egressConn{Conn: &measuredEgress{Conn: conn, pool: pool, proxyID: ""}, UsedFallback: fallback, ConnectTime: elapsed}, nil
}

func (pool *egressPool) openProxy(ctx context.Context, target string, deadline time.Time) (egressConn, error) {
	order := pool.candidates(time.Now())
	lastErr := errNoEgressProxy
	for i, index := range order {
		if err := ctx.Err(); err != nil {
			return egressConn{}, err
		}
		started := time.Now()
		remaining := deadline.Sub(started)
		if remaining <= 0 {
			return egressConn{}, errors.Join(lastErr, context.DeadlineExceeded)
		}
		proxy := pool.proxies[index].config
		share := remaining / time.Duration(len(order)-i)
		attemptEnd := started.Add(min(remaining, max(share, 500*time.Millisecond)))
		attempt, cancel := context.WithDeadline(ctx, attemptEnd)
		conn, err := pool.dialProxy(attempt, tunnel.Proxy{
			Type: tunnel.SOCKS5, Address: proxy.Address, Login: proxy.Login, Password: proxy.Password,
		}, target)
		elapsed := time.Since(started)
		cancel()
		pool.recordAttempt(proxy.ID, elapsed, err, false)
		if err == nil {
			return egressConn{Conn: &measuredEgress{Conn: conn, pool: pool, proxyID: proxy.ID}, ProxyID: proxy.ID, ConnectTime: elapsed}, nil
		}
		if ctx.Err() != nil {
			return egressConn{}, ctx.Err()
		}
		if errors.Is(err, tunnel.ErrProxyConnection) || errors.Is(err, tunnel.ErrProxyAuth) {
			pool.markUnavailable(index, time.Now())
		}
		lastErr = fmt.Errorf("egress proxy %q: %w", proxy.ID, err)
	}
	return egressConn{}, lastErr
}

func (pool *egressPool) markUnavailable(index int, now time.Time) {
	pool.mu.Lock()
	pool.proxies[index].unavailableUntil = now.Add(egressRetryDelay)
	pool.mu.Unlock()
}

func (pool *egressPool) candidates(now time.Time) []int {
	pool.mu.Lock()
	defer pool.mu.Unlock()
	pool.streams++
	explore := false
	if pool.selection == selectFastest && pool.streams%10 == 0 {
		for _, proxy := range pool.proxies {
			if !proxy.measuredAt.IsZero() && !now.Before(proxy.unavailableUntil) {
				explore = true
				break
			}
		}
	}
	cursor := &pool.roundRobinCursor
	if explore {
		cursor = &pool.explorationCursor
	}
	order := make([]int, 0, len(pool.proxies))
	for offset := range pool.proxies {
		index := (*cursor + offset) % len(pool.proxies)
		if !now.Before(pool.proxies[index].unavailableUntil) {
			order = append(order, index)
		}
	}
	if pool.selection == selectFastest {
		sort.SliceStable(order, func(i, j int) bool {
			left := pool.proxies[order[i]]
			right := pool.proxies[order[j]]
			if explore {
				return left.measuredAt.Before(right.measuredAt)
			}
			return left.bytesPerSecond > right.bytesPerSecond
		})
	}
	if len(order) > 0 {
		*cursor = (order[0] + 1) % len(pool.proxies)
	}
	return order
}

// recordTransfer updates the ranking with a completed payload measurement.
// The stream engine supplies observations of payload bytes and transfer time.
func (pool *egressPool) recordTransfer(proxyID string, bytes int64, duration time.Duration) {
	index, exists := pool.proxyIndex[proxyID]
	if !exists || bytes <= 0 || duration <= 0 {
		return
	}
	rate := float64(bytes) / duration.Seconds()
	pool.mu.Lock()
	defer pool.mu.Unlock()
	state := &pool.proxies[index]
	if !state.measuredAt.IsZero() {
		rate = 0.75*state.bytesPerSecond + 0.25*rate
	}
	state.bytesPerSecond = rate
	state.measuredAt = time.Now()
}
