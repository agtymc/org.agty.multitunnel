package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"reflect"
	"strings"
	"testing"
	"time"

	"org.agty.multitunnel/internal/tunnel"
)

func TestEgressConfiguration(t *testing.T) {
	defaultPool, err := newEgressPool(egressConfig{})
	if err != nil || defaultPool.mode != egressDirect || defaultPool.selection != selectFastest || !defaultPool.directFallback {
		t.Fatalf("default pool: %v", err)
	}
	for _, input := range []string{
		`{"mode":"invalid"}`,
		`{"selection":"invalid"}`,
		`{"mode":"socks5"}`,
		`{"mode":"proxy","proxies":[{"id":"a","address":"localhost:1080"}]}`,
		`{"mode":"proxy","proxies":[{"id":"a","type":"https","address":"localhost:1080"}]}`,
		`{"mode":"proxy","proxies":[{"id":"a","type":"http","address":"localhost:8080","login":"bad:login","password":"redact-me"}]}`,
		`{"proxies":[{"address":"localhost:1080"}]}`,
		`{"proxies":[{"id":"a","address":"localhost:1080"},{"id":"a","address":"localhost:1081"}]}`,
		`{"proxies":[{"id":"a","address":"localhost"}]}`,
		`{"proxies":[{"id":"a","address":"localhost:1080","password":"redact-me"}]}`,
	} {
		var cfg egressConfig
		if err := json.Unmarshal([]byte(input), &cfg); err != nil {
			t.Fatal(err)
		}
		if _, err := newEgressPool(cfg); err == nil || strings.Contains(err.Error(), "redact-me") {
			t.Fatalf("invalid egress configuration: got %v", err)
		}
	}
	proxies := make([]egressProxy, 200)
	for i := range proxies {
		proxies[i] = egressProxy{ID: fmt.Sprintf("exit-%d", i), Address: "localhost:1080"}
	}
	large := testEgressPool(t, egressConfig{Mode: egressSOCKS5, Proxies: proxies})
	if got := len(large.candidates(time.Now())); got != len(proxies) || cap(large.slots) >= got {
		t.Fatalf("candidates %d, concurrency %d; want all %d exits with a separate concurrency limit", got, cap(large.slots), len(proxies))
	}
}

func TestEgressSelection(t *testing.T) {
	for _, method := range []string{selectAnyAvailable, selectFastest} {
		pool := testEgressPool(t, egressConfig{Mode: egressSOCKS5, Selection: method, Proxies: testProxies(4)})
		for i := 0; i < 12; i++ {
			if got := pool.candidates(time.Now())[0]; got != i%4 {
				t.Fatalf("%s without measurements, stream %d: index %d, want index %d", method, i+1, got, i%4)
			}
		}
	}
	pool := testEgressPool(t, egressConfig{Mode: egressSOCKS5, Selection: selectFastest, Proxies: testProxies(4)})
	pool.recordTransfer("exit-0", 300, time.Second)
	pool.recordTransfer("exit-0", 100, time.Second)
	pool.recordTransfer("exit-1", 200, time.Second)
	if got := pool.proxies[0].bytesPerSecond; got != 250 {
		t.Fatalf("smoothed rate: got %v, want 250", got)
	}
	for stream := 1; stream <= 30; stream++ {
		want := 0
		switch stream {
		case 10:
			want = 2
		case 20:
			want = 3
		case 30:
			want = 0
		}
		if got := pool.candidates(time.Now())[0]; got != want {
			t.Fatalf("stream %d: selected proxy %d, want %d", stream, got, want)
		}
		if stream == 20 {
			pool.recordTransfer("exit-2", 100, time.Second)
			pool.recordTransfer("exit-3", 100, time.Second)
		}
	}
}

func TestEgressRetriesAndCooldown(t *testing.T) {
	for _, failure := range []error{tunnel.ErrProxyConnection, tunnel.ErrProxyAuth, tunnel.ErrProxyDestination} {
		t.Run(failure.Error(), func(t *testing.T) {
			fallback := false
			proxies := testProxies(2)
			pool := testEgressPool(t, egressConfig{Mode: egressSOCKS5, Proxies: proxies, AllowDirectFallback: &fallback})
			var attempts []string
			pool.dialProxy = func(_ context.Context, proxy tunnel.Proxy, target string) (net.Conn, error) {
				attempts = append(attempts, proxy.Address)
				if target == testTarget && proxy.Address == proxies[0].Address {
					return nil, failure
				}
				return testEgressConn(), nil
			}
			conn, err := pool.Open(context.Background(), testTarget)
			if err != nil || conn.ProxyID != proxies[1].ID || !reflect.DeepEqual(attempts, []string{proxies[0].Address, proxies[1].Address}) {
				t.Fatalf("retry: proxy=%q attempts=%v error=%v", conn.ProxyID, attempts, err)
			}
			defer conn.Conn.Close()
			pool.roundRobinCursor = 0
			other, err := pool.Open(context.Background(), "other.test:443")
			want := proxies[1].ID
			if failure == tunnel.ErrProxyDestination {
				want = proxies[0].ID
			}
			if err != nil || other.ProxyID != want {
				t.Fatalf("different destination: got proxy %q error %v, want %q", other.ProxyID, err, want)
			}
			defer other.Conn.Close()
			if got := len(pool.candidates(time.Now().Add(egressRetryDelay))); got != 2 {
				t.Fatalf("after cooldown: %d proxies available, want two", got)
			}
		})
	}
}

func TestEgressFallbackPolicyAndBudget(t *testing.T) {
	strict := false
	for _, tc := range []struct {
		name     string
		mode     string
		fallback *bool
		proxy    bool
		direct   bool
	}{
		{"direct mode", egressDirect, nil, false, true},
		{"fallback by default", egressSOCKS5, nil, true, true},
		{"strict socks5", egressSOCKS5, &strict, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pool := testEgressPool(t, egressConfig{Mode: tc.mode, Proxies: testProxies(1), AllowDirectFallback: tc.fallback})
			var triedProxy, triedDirect bool
			var proxyDeadline, directDeadline time.Time
			pool.dialProxy = func(ctx context.Context, _ tunnel.Proxy, _ string) (net.Conn, error) {
				triedProxy = true
				proxyDeadline, _ = ctx.Deadline()
				return nil, tunnel.ErrProxyDestination
			}
			pool.dialDirect = func(ctx context.Context, network, target string) (net.Conn, error) {
				triedDirect = true
				directDeadline, _ = ctx.Deadline()
				if network != "tcp" || target != testTarget {
					t.Fatalf("direct dial: %s %s", network, target)
				}
				return testEgressConn(), nil
			}
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			conn, err := pool.Open(ctx, testTarget)
			if triedProxy != tc.proxy || triedDirect != tc.direct {
				t.Fatalf("proxy tried=%t, direct tried=%t", triedProxy, triedDirect)
			}
			if tc.direct {
				if err != nil || conn.ProxyID != "" || conn.UsedFallback != tc.proxy {
					t.Fatalf("direct result: %+v, error %v", conn, err)
				}
				defer conn.Conn.Close()
				if tc.proxy && !proxyDeadline.Before(directDeadline) {
					t.Fatal("no time reserved for direct fallback")
				}
			} else if !errors.Is(err, tunnel.ErrProxyDestination) || conn.Conn != nil {
				t.Fatalf("strict mode: %+v, error %v", conn, err)
			}
		})
	}
}

func TestEgressMixedProxyConnect(t *testing.T) {
	listener, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	_ = listener.SetDeadline(time.Now().Add(5 * time.Second))
	var exits []egressProxy
	for _, protocol := range []string{tunnel.SOCKS5, tunnel.HTTP} {
		for _, auth := range []bool{false, true} {
			proxy := startTestProxy(t, listener.Addr().String(), protocol, auth)
			exits = append(exits, egressProxy{ID: fmt.Sprintf("%s-%t", protocol, auth), Type: protocol,
				Address: proxy.Address, Login: proxy.Login, Password: proxy.Password})
		}
	}
	done := make(chan error, 1)
	go func() {
		for range exits {
			peer, err := listener.Accept()
			if err != nil {
				done <- err
				return
			}
			_ = peer.SetDeadline(time.Now().Add(5 * time.Second))
			// A reply is sent only after the client half-closes its write side.
			request, err := io.ReadAll(peer)
			if err == nil {
				_, err = peer.Write(request)
			}
			_ = peer.Close()
			if err != nil {
				done <- err
				return
			}
		}
		done <- nil
	}()
	strict := false
	pool := testEgressPool(t, egressConfig{Mode: egressViaProxy, Selection: selectAnyAvailable, Proxies: exits, AllowDirectFallback: &strict})
	for _, exit := range exits {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		conn, err := pool.Open(ctx, testTarget)
		cancel()
		if err != nil || conn.ProxyID != exit.ID {
			t.Fatalf("expected proxy %q, got %q with error %v", exit.ID, conn.ProxyID, err)
		}
		defer conn.Conn.Close()
		_ = conn.Conn.SetDeadline(time.Now().Add(3 * time.Second))
		if _, err := io.WriteString(conn.Conn, "test"); err != nil {
			t.Fatal(err)
		}
		if err := conn.Conn.(interface{ CloseWrite() error }).CloseWrite(); err != nil {
			t.Fatal(err)
		}
		var echo [4]byte
		if _, err := io.ReadFull(conn.Conn, echo[:]); err != nil || string(echo[:]) != "test" {
			t.Fatalf("echo = %q, error %v", echo, err)
		}
		_ = conn.Conn.Close()
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestEgressFallbackConnectsToLocalDestination(t *testing.T) {
	listener, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	_ = listener.SetDeadline(time.Now().Add(3 * time.Second))
	pool := testEgressPool(t, egressConfig{Mode: egressSOCKS5, Proxies: testProxies(1)})
	pool.dialProxy = func(context.Context, tunnel.Proxy, string) (net.Conn, error) {
		return nil, tunnel.ErrProxyConnection
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	conn, err := pool.Open(ctx, listener.Addr().String())
	if err != nil || !conn.UsedFallback || conn.ProxyID != "" {
		t.Fatalf("fallback: %+v, error %v", conn, err)
	}
	defer conn.Conn.Close()
	peer, err := listener.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	if conn.Conn.LocalAddr().String() != peer.RemoteAddr().String() {
		t.Fatal("fallback connection did not reach the destination directly")
	}
}

func TestEgressRankingUsesTransferredBytes(t *testing.T) {
	pool := testEgressPool(t, egressConfig{Mode: egressSOCKS5, Proxies: testProxies(2)})
	pool.dialProxy = func(context.Context, tunnel.Proxy, string) (net.Conn, error) {
		conn, peer := net.Pipe()
		go func() {
			_, _ = io.Copy(io.Discard, peer)
			_ = peer.Close()
		}()
		return conn, nil
	}
	conn, err := pool.openStream(context.Background(), testTarget)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.WriteString(conn, "real payload"); err != nil {
		t.Fatal(err)
	}
	_ = conn.Close()
	if pool.proxies[0].bytesPerSecond <= 0 || !pool.proxies[1].measuredAt.IsZero() {
		t.Fatal("only the egress that carried useful data should be ranked")
	}
	if got := pool.candidates(time.Now())[0]; got != 0 {
		t.Fatalf("measured exit should rank first, got index %d", got)
	}
}

func testEgressPool(t testing.TB, cfg egressConfig) *egressPool {
	t.Helper()
	pool, err := newEgressPool(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return pool
}

func testProxies(count int) []egressProxy {
	proxies := make([]egressProxy, count)
	for i := range proxies {
		proxies[i] = egressProxy{ID: fmt.Sprintf("exit-%d", i), Address: fmt.Sprintf("127.0.0.1:%d", 1080+i)}
	}
	return proxies
}

func testEgressConn() net.Conn {
	conn, peer := net.Pipe()
	_ = peer.Close()
	return conn
}
