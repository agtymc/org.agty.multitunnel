package main

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"net/http"
	"net/url"
	"sync/atomic"
	"testing"
	"time"

	"org.agty.multitunnel/internal/frontend"
	"org.agty.multitunnel/internal/mux"
	"org.agty.multitunnel/internal/tunnel"
)

func TestClientDoesNotBypassUnavailableServer(t *testing.T) {
	const server = "remote.test:9000"
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Second)
	defer cancel()
	proxyConfig := frontend.Config{Address: "127.0.0.1"}
	upstream, err := frontend.Listen(proxyConfig)
	if err != nil {
		t.Fatal(err)
	}
	var unexpectedConnect atomic.Bool
	attempts := make(chan struct{}, 2)
	upstreamDone := make(chan error, 1)
	go func() {
		upstreamDone <- frontend.Serve(ctx, upstream, proxyConfig, func(_ context.Context, target string) (*mux.Stream, error) {
			if target != server {
				unexpectedConnect.Store(true)
			}
			select {
			case attempts <- struct{}{}:
			default:
			}
			return nil, &mux.OpenError{Status: mux.OpenFailed}
		})
	}()
	defer func() {
		cancel()
		if err := <-upstreamDone; err != nil && !errors.Is(err, net.ErrClosed) {
			t.Error(err)
		}
	}()

	destination, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer destination.Close()

	cfg := config{
		ServerAddress:  server,
		SOCKSHTTPProxy: proxyConfig,
		Tunnels: []tunnelConfig{
			{Type: tunnel.HTTP, Address: "127.0.0.1", Port: uint16(upstream.HTTP.Addr().(*net.TCPAddr).Port)},
			{Type: tunnel.SOCKS5, Address: "127.0.0.1", Port: uint16(upstream.SOCKS.Addr().(*net.TCPAddr).Port)},
		},
	}
	listeners, err := frontend.Listen(cfg.SOCKSHTTPProxy)
	if err != nil {
		t.Fatal(err)
	}
	stopped := make(chan error, 1)
	go func() {
		stopped <- runClient(ctx, cfg, &tls.Config{ServerName: "remote.test"}, configuredDialer{}, newClientState(cfg), listeners)
	}()
	defer func() {
		cancel()
		if err := <-stopped; err != nil && !errors.Is(err, net.ErrClosed) {
			t.Error(err)
		}
	}()

	for range cfg.Tunnels {
		select {
		case <-attempts:
		case <-ctx.Done():
			t.Fatal("both entry proxies must receive a connection attempt before the retry interval")
		}
	}
	target := destination.Addr().String()
	// Let each frontend's real open deadline expire while its requester is live.
	// Run them together so the test only waits for one recovery period.
	t.Run("requests", func(t *testing.T) {
		t.Run("SOCKS5", func(t *testing.T) {
			t.Parallel()
			proxy := tunnel.Proxy{Type: tunnel.SOCKS5, Address: listeners.SOCKS.Addr().String()}
			conn, err := tunnel.DialProxy(ctx, proxy, target)
			if err == nil {
				_ = conn.Close()
			}
			var reply *tunnel.SOCKSReplyError
			if !errors.As(err, &reply) || reply.Code != byte(mux.OpenTimeout) {
				t.Fatalf("expected SOCKS open timeout reply, got %v", err)
			}
		})
		for _, method := range []string{http.MethodConnect, http.MethodGet} {
			t.Run(method, func(t *testing.T) {
				t.Parallel()
				transport := &http.Transport{Proxy: http.ProxyURL(&url.URL{Scheme: "http", Host: listeners.HTTP.Addr().String()})}
				defer transport.CloseIdleConnections()
				req, err := http.NewRequestWithContext(ctx, method, "http://"+target, nil)
				if err != nil {
					t.Fatal(err)
				}
				if method == http.MethodConnect {
					req.URL.Opaque = target // CONNECT uses the authority form through an HTTP proxy.
				}
				response, err := (&http.Client{Transport: transport}).Do(req)
				if err != nil {
					t.Fatalf("expected an HTTP response from the proxy: %v", err)
				}
				defer response.Body.Close()
				if response.StatusCode != http.StatusGatewayTimeout {
					t.Errorf("proxy returned %s, want 504", response.Status)
				}
			})
		}
	})
	if unexpectedConnect.Load() {
		t.Fatal("an entry proxy received a target other than the configured server")
	}
	if err := destination.SetDeadline(time.Now().Add(25 * time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	conn, err := destination.Accept()
	if err == nil {
		_ = conn.Close()
		t.Fatal("an application connection reached the destination directly")
	}
	if timeout, ok := err.(net.Error); !ok || !timeout.Timeout() {
		t.Fatalf("check for direct connections: %v", err)
	}
}
