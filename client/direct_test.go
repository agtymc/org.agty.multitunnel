package main

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"org.agty.multitunnel/internal/frontend"
	"org.agty.multitunnel/internal/mux"
	"org.agty.multitunnel/internal/protocol"
	"org.agty.multitunnel/internal/tunnel"
)

func TestDirectTunnelConfiguration(t *testing.T) {
	for _, tc := range []struct {
		name       string
		routes     string
		count      int
		typ        proxyType
		errorField string
	}{
		{"null", `"tunnels":null,"direct_tunnels":5`, 5, directTunnel, ""},
		{"omitted", `"direct_tunnels":2`, 2, directTunnel, ""},
		{"proxy priority", `"tunnels":[{"type":"http","address":"example.test","port":8080}],"direct_tunnels":5`, 1, proxyHTTP, ""},
		{"inactive value ignored", `"tunnels":[{"type":"socks5","address":"example.test","port":1080}],"direct_tunnels":"ignored"`, 1, proxySOCKS5, ""},
		{"empty proxy array", `"tunnels":[],"direct_tunnels":5`, 0, "", "tunnels"},
		{"zero", `"tunnels":null,"direct_tunnels":0`, 0, "", "direct_tunnels"},
		{"negative", `"tunnels":null,"direct_tunnels":-2`, 0, "", "direct_tunnels"},
		{"missing count", `"tunnels":null`, 0, "", "direct_tunnels"},
		{"null count", `"tunnels":null,"direct_tunnels":null`, 0, "", "direct_tunnels"},
		{"fractional", `"tunnels":null,"direct_tunnels":1.5`, 0, "", "direct_tunnels"},
		{"direct as proxy type", `"tunnels":[{"type":"direct","address":"example.test","port":9000}],"direct_tunnels":5`, 0, "", "tunnels[0].type"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := loadTestRoutingConfig(t, "remote.test:9000", tc.routes)
			if tc.errorField != "" {
				if err == nil || !strings.Contains(err.Error(), tc.errorField) {
					t.Fatalf("want error for %s, got %v", tc.errorField, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if count := cfg.tunnelCount(); count != tc.count {
				t.Fatalf("got %d tunnels, want %d", count, tc.count)
			}
			for i := range cfg.tunnelCount() {
				if got := cfg.tunnelAt(i).Type; got != tc.typ {
					t.Fatalf("tunnel %d has type %q, want %q", i+1, got, tc.typ)
				}
			}
		})
	}
}

func loadTestRoutingConfig(t *testing.T, address, routes string) (config, error) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.json")
	encoded, err := json.Marshal(address)
	if err != nil {
		t.Fatal(err)
	}
	body := fmt.Sprintf(`{"server_address":%s,"token":"test-direct-token",
		"socks_http_proxy":{"address":"127.0.0.1","socks5_port":1080,"http_port":8080},%s}`, encoded, routes)
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return loadConfig(path)
}

func TestDirectTunnelsRegisterAndForward(t *testing.T) {
	const count = 3
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()
	destination := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "over MultiTunnel")
	}))
	defer destination.Close()
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	cfg, err := loadTestRoutingConfig(t, listener.Addr().String(), `"tunnels":null,"direct_tunnels":3`)
	if err != nil {
		t.Fatal(err)
	}
	clientTLS, err := cfg.tlsConfig(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	clientTLS.RootCAs = destination.Client().Transport.(*http.Transport).TLSClientConfig.RootCAs
	serverTLS := &tls.Config{Certificates: destination.TLS.Certificates}
	id := protocol.SessionID{1}
	target := strings.TrimPrefix(destination.URL, "https://")
	opened := make(chan string, 1)
	engine := mux.NewSession(ctx, id, func(ctx context.Context, address string) (net.Conn, error) {
		if address != target {
			return nil, fmt.Errorf("unexpected destination %q", address)
		}
		opened <- address
		var dialer net.Dialer
		return dialer.DialContext(ctx, "tcp", address)
	})
	defer engine.Close()
	hellos := make(chan protocol.Frame, count)
	peerDone := make(chan struct{})
	var peers sync.WaitGroup
	go func() {
		defer close(peerDone)
		defer peers.Wait()
		for range count {
			raw, err := listener.Accept()
			if err != nil {
				return
			}
			peers.Add(1)
			go func() {
				defer peers.Done()
				defer raw.Close()
				conn := tls.Server(raw, serverTLS)
				err := tunnelHandshakeForTest(ctx, conn, id, cfg.Token, hellos)
				if err == nil {
					_ = engine.RunLink(ctx, conn, false)
				} else if ctx.Err() == nil {
					t.Error(err)
				}
			}()
		}
	}()
	defer func() {
		cancel()
		_ = listener.Close()
		<-peerDone
	}()
	listeners, err := frontend.Listen(frontend.Config{Address: "127.0.0.1"})
	if err != nil {
		t.Fatal(err)
	}
	state := newClientState(cfg)
	done := make(chan error, 1)
	go func() { done <- runClient(ctx, cfg, clientTLS, configuredDialer{}, state, listeners) }()
	defer func() {
		cancel()
		if err := <-done; err != nil && !errors.Is(err, net.ErrClosed) {
			t.Error(err)
		}
	}()

	var initial int
	for range count {
		select {
		case hello := <-hellos:
			switch hello.SessionID {
			case (protocol.SessionID{}):
				initial++
			case id:
			default:
				t.Fatalf("unexpected HELLO session ID: %x", hello.SessionID)
			}
		case <-ctx.Done():
			t.Fatal("direct tunnels did not send their TLS HELLO")
		}
	}
	if initial != 1 {
		t.Fatalf("got %d initial registrations, want one shared session", initial)
	}

	transport := &http.Transport{
		Proxy:           http.ProxyURL(&url.URL{Scheme: "http", Host: listeners.HTTP.Addr().String()}),
		TLSClientConfig: clientTLS,
	}
	defer transport.CloseIdleConnections()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, destination.URL, nil)
	if err != nil {
		t.Fatal(err)
	}
	response, err := (&http.Client{Transport: transport}).Do(req)
	if err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(response.Body)
	_ = response.Body.Close()
	if err != nil || string(data) != "over MultiTunnel" || response.StatusCode != http.StatusOK {
		t.Fatalf("GET through direct tunnels: %s %q, %v", response.Status, data, err)
	}
	select {
	case <-opened:
	default:
		t.Fatal("request did not open a stream on the server side")
	}

	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for len(state.session.Snapshot().Tunnels) != count {
		select {
		case <-ticker.C:
		case <-ctx.Done():
			t.Fatal("direct TLS links did not become active")
		}
	}
	for _, tunnel := range state.snapshot().Configured {
		if tunnel.Type != "direct" || tunnel.State != "registered" {
			t.Fatalf("unexpected direct tunnel state: %+v", tunnel)
		}
	}
}

func tunnelHandshakeForTest(ctx context.Context, conn net.Conn, id protocol.SessionID, token string, hellos chan<- protocol.Frame) error {
	return tunnel.WithDeadline(ctx, conn, func() error {
		hello, err := protocol.ReadFrame(conn)
		if err != nil {
			return err
		}
		if hello.Type != protocol.TypeHello || string(hello.Payload) != token {
			return fmt.Errorf("expected authenticated tunnel registration")
		}
		hellos <- hello
		return protocol.WriteFrame(conn, protocol.Frame{
			Type: protocol.TypeHelloAck, SessionID: id, Payload: []byte{byte(protocol.HelloSuccess)},
		})
	})
}
