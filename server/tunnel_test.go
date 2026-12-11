package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"sync"
	"testing"
	"time"

	"org.agty.multitunnel/internal/mux"
	"org.agty.multitunnel/internal/protocol"
	"org.agty.multitunnel/internal/tunnel"
)

const (
	testToken  = "test multi-tunnel token"
	testHost   = "multitunnel.test"
	testTarget = testHost + ":443"
)

func TestTenProxyTunnelsShareSession(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	address, clientTLS, sessions := startTestServer(t)
	proxies := make([]tunnel.Proxy, 10)
	for i := range proxies {
		typ := tunnel.SOCKS5
		if i%3 == 2 {
			typ = tunnel.HTTP
		}
		proxies[i] = startTestProxy(t, address, typ, i%2 == 0)
	}

	var session tunnel.ClientSession
	connections := make([]*tunnel.ClientConn, len(proxies))
	registered := make([]protocol.SessionID, len(proxies))
	defer func() {
		for _, conn := range connections {
			if conn != nil {
				_ = conn.Close()
			}
		}
	}()
	var workers sync.WaitGroup
	for i := range proxies {
		workers.Add(1)
		go func(i int) {
			defer workers.Done()
			conn, err := connectTestTunnel(ctx, proxies[i], clientTLS)
			if err != nil {
				t.Errorf("tunnel %d: %v", i+1, err)
				return
			}
			connections[i] = conn
			registered[i], err = session.Register(ctx, conn, []byte(testToken))
			if err != nil {
				t.Errorf("tunnel %d: registration: %v", i+1, err)
				return
			}
			if err := conn.Ping(ctx, uint64(i+1)); err != nil {
				t.Errorf("tunnel %d: %v", i+1, err)
			}
		}(i)
	}
	workers.Wait()
	if t.Failed() {
		return
	}
	for i, id := range registered {
		if id == (protocol.SessionID{}) || id != registered[0] {
			t.Fatalf("tunnel %d: session ID mismatch", i+1)
		}
	}
	sessions.mu.Lock()
	active := sessions.active[registered[0]]
	sessionCount := len(sessions.active)
	sessions.mu.Unlock()
	if active != 10 || sessionCount != 1 {
		t.Fatalf("got %d tunnels in %d sessions; want 10 tunnels in one session", active, sessionCount)
	}
	_ = connections[0].Close()
	if err := connections[9].Ping(ctx, 100); err != nil {
		t.Fatalf("other tunnel after closing first: %v", err)
	}
}

func TestTunnelRejectsWrongTokenUnknownSessionAndUntrustedTLS(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	address, clientTLS, _ := startTestServer(t)
	for _, tc := range []struct {
		name    string
		token   string
		session protocol.SessionID
		want    error
	}{
		{"wrong token", "bad token", protocol.SessionID{}, tunnel.ErrAuthentication},
		{"unknown session", testToken, protocol.SessionID{1}, tunnel.ErrSessionUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proxy := startTestProxy(t, address, tunnel.SOCKS5, false)
			conn, err := connectTestTunnel(ctx, proxy, clientTLS)
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			if _, err := conn.Register(ctx, tc.session, []byte(tc.token)); !errors.Is(err, tc.want) {
				t.Fatalf("registration: got %v, want %v", err, tc.want)
			}
		})
	}
	t.Run("untrusted TLS", func(t *testing.T) {
		untrusted := clientTLS.Clone()
		untrusted.RootCAs = x509.NewCertPool()
		proxy := startTestProxy(t, address, tunnel.HTTP, false)
		conn, err := connectTestTunnel(ctx, proxy, untrusted)
		if conn != nil {
			_ = conn.Close()
		}
		var unknown x509.UnknownAuthorityError
		if !errors.As(err, &unknown) {
			t.Fatalf("TLS: got %v, want unknown authority", err)
		}
	})
}

func TestSessionRecoveryAndExpiry(t *testing.T) {
	registry := newSessionRegistry(testToken, nil)
	t.Cleanup(registry.Close)
	ctx := context.Background()
	id, status, err := registry.Register(ctx, protocol.SessionID{}, []byte(testToken))
	if err != nil || status != protocol.HelloSuccess {
		t.Fatalf("create session: status %d, error %v", status, err)
	}
	if _, status, err := registry.Register(ctx, id, []byte(testToken)); err != nil || status != protocol.HelloSuccess {
		t.Fatalf("join session: status %d, error %v", status, err)
	}
	registry.Release(id)
	if _, status, err := registry.Register(ctx, id, []byte(testToken)); err != nil || status != protocol.HelloSuccess {
		t.Fatalf("join session with remaining tunnel: status %d, error %v", status, err)
	}
	registry.Release(id)
	registry.Release(id)
	if returned, status, err := registry.Register(ctx, id, []byte(testToken)); err != nil || status != protocol.HelloSuccess || returned != id {
		t.Fatalf("resume after losing all tunnels: status %d, error %v", status, err)
	}
	registry.Release(id)
	registry.mu.Lock()
	registry.idle[id].deadline = time.Now().Add(-time.Second)
	registry.mu.Unlock()
	if _, status, err := registry.Register(ctx, id, []byte(testToken)); err != nil || status != protocol.HelloUnavailable {
		t.Fatalf("join released session: status %d, error %v", status, err)
	}
}

func TestSessionRecoveryTimerClosesPendingStreams(t *testing.T) {
	registry := newSessionRegistry(testToken, nil)
	t.Cleanup(registry.Close)
	registry.retention = 30 * time.Millisecond
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	id, status, err := registry.Register(ctx, protocol.SessionID{}, []byte(testToken))
	if err != nil || status != protocol.HelloSuccess {
		t.Fatalf("initial registration: %d, %v", status, err)
	}
	session := registry.Streams(ctx, id)
	registry.Release(id)
	if _, err := session.Open(ctx, testTarget); !errors.Is(err, mux.ErrClosed) {
		t.Fatalf("pending open after expiry: got %v, want closed session", err)
	}
	if _, status, err := registry.Register(ctx, id, []byte(testToken)); err != nil || status != protocol.HelloUnavailable {
		t.Fatalf("expired session accepted: status %d, error %v", status, err)
	}
}

func connectTestTunnel(ctx context.Context, proxy tunnel.Proxy, config *tls.Config) (*tunnel.ClientConn, error) {
	raw, err := tunnel.DialProxy(ctx, proxy, testTarget)
	if err != nil {
		return nil, err
	}
	conn, err := tunnel.SecureClient(ctx, raw, config)
	if err != nil {
		_ = raw.Close()
	}
	return conn, err
}

func startTestServer(t testing.TB) (string, *tls.Config, *sessionRegistry) {
	t.Helper()
	return startLoopbackServer(t, nil)
}

func startLoopbackServer(t testing.TB, opener mux.Opener) (string, *tls.Config, *sessionRegistry) {
	t.Helper()
	return startLoopbackServerWithDiagnostics(t, opener, nil)
}

func startLoopbackServerWithDiagnostics(t testing.TB, opener mux.Opener, service func(func() mux.Snapshot) mux.Opener) (string, *tls.Config, *sessionRegistry) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	public, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	template := x509.Certificate{
		SerialNumber: big.NewInt(1), DNSNames: []string{testHost},
		NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour),
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, &template, &template, public, private)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(cert)
	serverTLS := &tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: private}}}
	clientTLS := &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: pool, ServerName: testHost}
	sessions := newSessionRegistry(testToken, opener)
	sessions.service = service
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- serve(ctx, listener, serverTLS, sessions, inboundPolicy{}) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
		sessions.Close()
	})
	return listener.Addr().String(), clientTLS, sessions
}

func startTestProxy(t testing.TB, upstream, typ string, auth bool) tunnel.Proxy {
	t.Helper()
	return startShapedTestProxy(t, upstream, typ, auth, 0)
}

func startShapedTestProxy(t testing.TB, upstream, typ string, auth bool, delay time.Duration) tunnel.Proxy {
	t.Helper()
	return startControlledTestProxy(t, upstream, typ, auth, delay, nil)
}

func startControlledTestProxy(t testing.TB, upstream, typ string, auth bool, delay time.Duration, reset <-chan struct{}) tunnel.Proxy {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	proxy := tunnel.Proxy{Type: typ, Address: listener.Addr().String()}
	if auth {
		proxy.Login, proxy.Password = "test-user", "test-password"
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		if reset != nil {
			go func() {
				select {
				case <-reset:
					_ = conn.(*net.TCPConn).SetLinger(0)
					_ = conn.Close()
				case <-done:
				}
			}()
		}
		_ = conn.SetDeadline(time.Now().Add(45 * time.Second))
		server, err := net.DialTimeout("tcp", upstream, 2*time.Second)
		if err != nil {
			t.Error(err)
			return
		}
		defer server.Close()
		_ = server.SetDeadline(time.Now().Add(45 * time.Second))
		reader := bufio.NewReader(conn)
		if typ == tunnel.SOCKS5 {
			err = acceptTestSOCKS5(conn, reader, proxy)
		} else {
			err = acceptTestHTTP(conn, reader, proxy)
		}
		if err != nil {
			t.Error(err)
			return
		}
		sent := make(chan struct{})
		go func() {
			_, _ = io.Copy(testProxyWriter(server, delay), reader)
			_ = server.(*net.TCPConn).CloseWrite()
			close(sent)
		}()
		_, _ = io.Copy(testProxyWriter(conn, delay), server)
		_ = conn.Close()
		<-sent
	}()
	t.Cleanup(func() {
		_ = listener.Close()
		<-done
	})
	return proxy
}

type delayedProxyWriter struct {
	writer io.Writer
	delay  time.Duration
}

func testProxyWriter(w io.Writer, delay time.Duration) io.Writer {
	if delay == 0 {
		return w
	}
	return delayedProxyWriter{writer: w, delay: delay}
}

func (w delayedProxyWriter) Write(data []byte) (int, error) {
	var written int
	for len(data) > 0 {
		time.Sleep(w.delay)
		size := min(16*1024, len(data))
		n, err := w.writer.Write(data[:size])
		written += n
		if err != nil {
			return written, err
		}
		if n != size {
			return written, io.ErrShortWrite
		}
		data = data[n:]
	}
	return written, nil
}

func acceptTestSOCKS5(conn net.Conn, reader io.Reader, proxy tunnel.Proxy) error {
	method := byte(0)
	if proxy.Password != "" {
		method = 2
	}
	if err := expectBytes(reader, []byte{5, 1, method}); err != nil {
		return err
	}
	if _, err := conn.Write([]byte{5, method}); err != nil {
		return err
	}
	if method == 2 {
		want := append([]byte{1, byte(len(proxy.Login))}, proxy.Login...)
		want = append(append(want, byte(len(proxy.Password))), proxy.Password...)
		if err := expectBytes(reader, want); err != nil {
			return err
		}
		if _, err := conn.Write([]byte{1, 0}); err != nil {
			return err
		}
	}
	want := append([]byte{5, 1, 0, 3, byte(len(testHost))}, testHost...)
	if err := expectBytes(reader, binary.BigEndian.AppendUint16(want, 443)); err != nil {
		return err
	}
	_, err := conn.Write([]byte{5, 0, 0, 1, 127, 0, 0, 1, 0, 0})
	return err
}

func acceptTestHTTP(conn net.Conn, reader *bufio.Reader, proxy tunnel.Proxy) error {
	request, err := http.ReadRequest(reader)
	if err != nil {
		return err
	}
	if request.Method != http.MethodConnect || request.Host != testTarget {
		return fmt.Errorf("incorrect HTTP CONNECT target or method")
	}
	want := &http.Request{Header: make(http.Header)}
	if proxy.Password != "" {
		want.SetBasicAuth(proxy.Login, proxy.Password)
	}
	if request.Header.Get("Proxy-Authorization") != want.Header.Get("Authorization") || request.Header.Get("Authorization") != "" {
		return fmt.Errorf("incorrect HTTP proxy authentication")
	}
	_, err = io.WriteString(conn, "HTTP/1.1 200 Connection Established\r\n\r\n")
	return err
}

func expectBytes(reader io.Reader, want []byte) error {
	got := make([]byte, len(want))
	if _, err := io.ReadFull(reader, got); err != nil {
		return err
	}
	if !bytes.Equal(got, want) {
		return fmt.Errorf("unexpected SOCKS5 handshake message")
	}
	return nil
}
