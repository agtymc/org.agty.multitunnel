package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"org.agty.multitunnel/internal/frontend"
	"org.agty.multitunnel/internal/mux"
	"org.agty.multitunnel/internal/tunnel"
)

func TestLocalSOCKSAndHTTPProxies(t *testing.T) {
	var logs synchronizedLog
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	pool := testEgressPool(t, egressConfig{})
	opener := func(ctx context.Context, target string) (net.Conn, error) {
		if target == "restricted.test:80" {
			return nil, &mux.OpenError{Status: mux.OpenForbidden}
		}
		return pool.openStream(ctx, target)
	}
	cfg := frontend.Config{Address: "127.0.0.1", Login: "user", Password: "test:password"}
	listeners := startProxyNetwork(t, ctx, 3, cfg, opener)
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.ProtoMajor == 1 {
			if err := http.NewResponseController(w).EnableFullDuplex(); err != nil {
				t.Error(err)
				return
			}
		}
		if r.Header.Get("Proxy-Authorization") != "" {
			t.Error("proxy credentials reached the destination")
		}
		w.Header().Set("Content-Type", "application/octet-stream")
		_, _ = io.Copy(w, r.Body)
	})
	plain := httptest.NewServer(handler)
	defer plain.Close()
	secure := httptest.NewTLSServer(handler)
	defer secure.Close()
	tlsConfig := secure.Client().Transport.(*http.Transport).TLSClientConfig.Clone()

	for _, variant := range []struct {
		name, target string
		transport    *http.Transport
	}{
		{"HTTP through HTTP proxy", plain.URL, httpFrontendTransport(listeners, cfg, nil)},
		{"HTTPS via HTTP CONNECT", secure.URL, httpFrontendTransport(listeners, cfg, tlsConfig)},
		{"HTTPS via SOCKS5", secure.URL, socksFrontendTransport(listeners, cfg, tlsConfig)},
	} {
		t.Run(variant.name, func(t *testing.T) {
			defer variant.transport.CloseIdleConnections()
			payload := bytes.Repeat([]byte{0x5a, 0x00, 0xff, 0x88}, 150000)
			request, err := http.NewRequestWithContext(ctx, http.MethodPost, variant.target, bytes.NewReader(payload))
			if err != nil {
				t.Fatal(err)
			}
			response, err := (&http.Client{Transport: variant.transport}).Do(request)
			if err != nil {
				t.Fatal(err)
			}
			defer response.Body.Close()
			body, err := io.ReadAll(response.Body)
			if err != nil || response.StatusCode != http.StatusOK || !bytes.Equal(body, payload) {
				t.Fatalf("got status %d, bytes %d, error %v", response.StatusCode, len(body), err)
			}
		})
	}
	noAuth := httpFrontendTransport(listeners, frontend.Config{}, nil)
	defer noAuth.CloseIdleConnections()
	assertHTTPStatus(t, ctx, noAuth, plain.URL, http.StatusProxyAuthRequired)
	if conn, err := tunnel.DialProxy(ctx, tunnel.Proxy{Type: tunnel.SOCKS5, Address: listeners.SOCKS.Addr().String()}, "restricted.test:80"); !errors.Is(err, tunnel.ErrProxyAuth) {
		if conn != nil {
			_ = conn.Close()
		}
		t.Fatalf("unauthenticated SOCKS5: got %v", err)
	}
	withAuth := httpFrontendTransport(listeners, cfg, nil)
	defer withAuth.CloseIdleConnections()
	assertHTTPStatus(t, ctx, withAuth, "http://restricted.test/", http.StatusForbidden)
	if conn, err := tunnel.DialProxy(ctx, tunnel.Proxy{Type: tunnel.SOCKS5, Address: listeners.SOCKS.Addr().String(), Login: cfg.Login, Password: cfg.Password}, "restricted.test:80"); err != nil {
		var reply *tunnel.SOCKSReplyError
		if !errors.As(err, &reply) || reply.Code != byte(mux.OpenForbidden) {
			t.Fatalf("SOCKS5 destination error: %v", err)
		}
	} else {
		_ = conn.Close()
		t.Fatal("SOCKS5 destination unexpectedly reachable")
	}
	pool.reportStats()
	output := logs.String()
	if !strings.Contains(output, "egress metrics") || !strings.Contains(output, "stream egress opened") {
		t.Fatal("expected per-stream and aggregate egress diagnostics")
	}
	for _, secret := range []string{testToken, cfg.Password, "test-password"} {
		if strings.Contains(output, secret) {
			t.Fatal("a test credential appeared in diagnostics")
		}
	}
}

type synchronizedLog struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (log *synchronizedLog) Write(data []byte) (int, error) {
	log.mu.Lock()
	defer log.mu.Unlock()
	return log.buf.Write(data)
}

func (log *synchronizedLog) String() string {
	log.mu.Lock()
	defer log.mu.Unlock()
	return log.buf.String()
}

func startProxyNetwork(t testing.TB, parent context.Context, count int, cfg frontend.Config, open mux.Opener) frontend.Listeners {
	t.Helper()
	return startShapedProxyNetwork(t, parent, make([]time.Duration, count), cfg, open, nil)
}

func startShapedProxyNetwork(t testing.TB, parent context.Context, delays []time.Duration, cfg frontend.Config, open mux.Opener, resetFirst <-chan struct{}) frontend.Listeners {
	t.Helper()
	ctx, cancel := context.WithCancel(parent)
	t.Cleanup(cancel)
	address, config, _ := startLoopbackServer(t, open)
	var session tunnel.ClientSession
	var links sync.WaitGroup
	t.Cleanup(func() {
		cancel()
		links.Wait()
	})
	for i, delay := range delays {
		var reset <-chan struct{}
		if i == 0 {
			reset = resetFirst
		}
		proxy := startControlledTestProxy(t, address, tunnel.SOCKS5, i%2 == 0, delay, reset)
		conn, err := connectTestTunnel(ctx, proxy, config)
		if err != nil {
			t.Fatal(err)
		}
		id, err := session.Register(ctx, conn, []byte(testToken))
		if err != nil {
			_ = conn.Close()
			t.Fatal(err)
		}
		links.Add(1)
		go func() {
			defer links.Done()
			_ = session.RunLink(ctx, conn, id)
			_ = conn.Close()
		}()
	}
	listeners, err := frontend.Listen(cfg)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- frontend.Serve(ctx, listeners, cfg, session.Open) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	})
	return listeners
}

func httpFrontendTransport(listeners frontend.Listeners, cfg frontend.Config, config *tls.Config) *http.Transport {
	proxy := &url.URL{Scheme: "http", Host: listeners.HTTP.Addr().String()}
	if cfg.Password != "" {
		proxy.User = url.UserPassword(cfg.Login, cfg.Password)
	}
	return &http.Transport{Proxy: http.ProxyURL(proxy), TLSClientConfig: config}
}

func socksFrontendTransport(listeners frontend.Listeners, cfg frontend.Config, config *tls.Config) *http.Transport {
	proxy := tunnel.Proxy{Type: tunnel.SOCKS5, Address: listeners.SOCKS.Addr().String(), Login: cfg.Login, Password: cfg.Password}
	return &http.Transport{
		TLSClientConfig: config,
		DialContext: func(ctx context.Context, _, target string) (net.Conn, error) {
			return tunnel.DialProxy(ctx, proxy, target)
		},
	}
}

func assertHTTPStatus(t *testing.T, ctx context.Context, transport *http.Transport, target string, want int) {
	t.Helper()
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		t.Fatal(err)
	}
	response, err := (&http.Client{Transport: transport}).Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != want {
		t.Fatalf("got HTTP %d, want %d", response.StatusCode, want)
	}
}
