package main

import (
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"log/slog"
	"math/rand"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"

	"org.agty.multitunnel/internal/frontend"
	"org.agty.multitunnel/internal/tunnel"
)

func TestMVPLargeFilesOverUnequalTunnels(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	upload := newTestFile(t, 8*1024*1024, 17)
	download := newTestFile(t, 8*1024*1024, 41)
	destination := startFileDestination(t, upload, download, nil)
	pool := testEgressPool(t, egressConfig{})
	cfg := frontend.Config{Address: "127.0.0.1"}
	listeners := startShapedProxyNetwork(t, ctx, mvpDelays(10), cfg, pool.openStream, nil)
	trust := destination.Client().Transport.(*http.Transport).TLSClientConfig.Clone()
	var workers sync.WaitGroup
	for i := 0; i < 4; i++ {
		workers.Add(1)
		go func(i int) {
			defer workers.Done()
			transport := socksFrontendTransport(listeners, cfg, trust)
			if i%2 == 0 {
				transport = httpFrontendTransport(listeners, cfg, trust)
			}
			defer transport.CloseIdleConnections()
			if err := transferTestFile(ctx, &http.Client{Transport: transport}, destination.URL, upload, download); err != nil {
				t.Errorf("application %d: %v", i+1, err)
			}
		}(i)
	}
	workers.Wait()
}

func TestMVPUploadContinuesAfterLosingOneTunnel(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	upload := newTestFile(t, 6*1024*1024, 17)
	download := newTestFile(t, 6*1024*1024, 41)
	reset := make(chan struct{})
	var once sync.Once
	destination := startFileDestination(t, upload, download, func(received int64) {
		if received >= upload.size/3 {
			once.Do(func() { close(reset) })
		}
	})
	pool := testEgressPool(t, egressConfig{})
	cfg := frontend.Config{Address: "127.0.0.1"}
	listeners := startShapedProxyNetwork(t, ctx, mvpDelays(3), cfg, pool.openStream, reset)
	trust := destination.Client().Transport.(*http.Transport).TLSClientConfig.Clone()
	transport := socksFrontendTransport(listeners, cfg, trust)
	defer transport.CloseIdleConnections()
	if err := transferTestFile(ctx, &http.Client{Transport: transport}, destination.URL, upload, download); err != nil {
		t.Fatal(err)
	}
	select {
	case <-reset:
	default:
		t.Fatal("the test did not interrupt a tunnel during upload")
	}
}

func TestMVPExitProxyResetIsolatesStream(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	upstream := echoDestination(t, ctx, 2)
	reset := make(chan struct{})
	broken := startControlledTestProxy(t, upstream, tunnel.SOCKS5, false, 0, reset)
	healthy := startTestProxy(t, upstream, tunnel.SOCKS5, true)
	strict := false
	pool := testEgressPool(t, egressConfig{
		Mode: egressSOCKS5, Selection: selectAnyAvailable, AllowDirectFallback: &strict,
		Proxies: []egressProxy{
			{ID: "reset", Address: broken.Address},
			{ID: "healthy", Address: healthy.Address, Login: healthy.Login, Password: healthy.Password},
		},
	})
	listeners := startProxyNetwork(t, ctx, 2, frontend.Config{Address: "127.0.0.1"}, pool.openStream)
	local := tunnel.Proxy{Type: tunnel.SOCKS5, Address: listeners.SOCKS.Addr().String()}
	open := func() net.Conn {
		t.Helper()
		conn, err := tunnel.DialProxy(ctx, local, testTarget)
		if err != nil {
			t.Fatal(err)
		}
		_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
		t.Cleanup(func() { _ = conn.Close() })
		return conn
	}
	testEcho := func(conn net.Conn, payload string) {
		t.Helper()
		if _, err := io.WriteString(conn, payload); err != nil {
			t.Fatal(err)
		}
		actual := make([]byte, len(payload))
		if _, err := io.ReadFull(conn, actual); err != nil || string(actual) != payload {
			t.Fatalf("echo %q, want %q, error %v", actual, payload, err)
		}
	}
	first, second := open(), open()
	testEcho(first, "before reset")
	testEcho(second, "before reset on the other stream")
	close(reset)
	var data [1]byte
	if n, err := first.Read(data[:]); n != 0 || err == nil {
		t.Fatalf("failed egress did not close its stream: read %d, error %v", n, err)
	} else if netError, ok := err.(net.Error); ok && netError.Timeout() {
		t.Fatalf("failed egress did not close its stream before the read deadline: %v", err)
	}
	testEcho(second, "after reset on the other stream")
}

func BenchmarkMVPFileTransfer(b *testing.B) {
	for _, count := range []int{1, 10} {
		b.Run(fmt.Sprintf("tunnels-%d", count), func(b *testing.B) {
			previous := slog.Default()
			slog.SetDefault(slog.New(slog.NewTextHandler(io.Discard, nil)))
			b.Cleanup(func() { slog.SetDefault(previous) })
			ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
			defer cancel()
			upload := newTestFile(b, 4*1024*1024, 17)
			download := newTestFile(b, 4*1024*1024, 41)
			destination := startFileDestination(b, upload, download, nil)
			pool := testEgressPool(b, egressConfig{})
			cfg := frontend.Config{Address: "127.0.0.1"}
			listeners := startShapedProxyNetwork(b, ctx, mvpDelays(count), cfg, pool.openStream, nil)
			transport := httpFrontendTransport(listeners, cfg, destination.Client().Transport.(*http.Transport).TLSClientConfig.Clone())
			defer transport.CloseIdleConnections()
			client := &http.Client{Transport: transport}
			b.SetBytes(upload.size + download.size)
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if err := transferTestFile(ctx, client, destination.URL, upload, download); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func mvpDelays(count int) []time.Duration {
	delays := make([]time.Duration, count)
	for i := range delays {
		delays[i] = time.Duration(1+i%4) * 500 * time.Microsecond
	}
	return delays
}

type testFile struct {
	file *os.File
	size int64
	hash string
}

func newTestFile(t testing.TB, size, seed int64) testFile {
	t.Helper()
	file, err := os.Create(filepath.Join(t.TempDir(), "payload.bin"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = file.Close() })
	digest := sha256.New()
	if _, err := io.CopyN(io.MultiWriter(file, digest), rand.New(rand.NewSource(seed)), size); err != nil {
		t.Fatal(err)
	}
	return testFile{file: file, size: size, hash: fmt.Sprintf("%x", digest.Sum(nil))}
}

func startFileDestination(t testing.TB, upload, download testFile, onUpload func(int64)) *httptest.Server {
	t.Helper()
	destination := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		digest := sha256.New()
		input := io.LimitReader(r.Body, upload.size+1)
		if onUpload != nil {
			input = &observedUpload{Reader: input, progress: onUpload}
		}
		n, err := io.Copy(digest, input)
		if err != nil || n != upload.size || fmt.Sprintf("%x", digest.Sum(nil)) != upload.hash {
			http.Error(w, "upload digest mismatch", http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Length", strconv.FormatInt(download.size, 10))
		_, _ = io.Copy(w, io.NewSectionReader(download.file, 0, download.size))
	}))
	t.Cleanup(destination.Close)
	return destination
}

type observedUpload struct {
	io.Reader
	progress func(int64)
	bytes    int64
}

func (input *observedUpload) Read(data []byte) (int, error) {
	n, err := input.Reader.Read(data)
	input.bytes += int64(n)
	input.progress(input.bytes)
	return n, err
}

func transferTestFile(ctx context.Context, client *http.Client, target string, upload, download testFile) error {
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, target, io.NewSectionReader(upload.file, 0, upload.size))
	if err != nil {
		return err
	}
	request.ContentLength = upload.size
	response, err := client.Do(request)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return fmt.Errorf("destination returned HTTP %d", response.StatusCode)
	}
	digest := sha256.New()
	n, err := io.Copy(digest, response.Body)
	if err != nil {
		return err
	}
	if n != download.size || fmt.Sprintf("%x", digest.Sum(nil)) != download.hash {
		return fmt.Errorf("download digest mismatch (%d of %d bytes)", n, download.size)
	}
	return nil
}

// BenchmarkConcurrentTransfers checks both digests for every application request.
// All requests in a batch share the same four tunnels.
func BenchmarkConcurrentTransfers(b *testing.B) {
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(io.Discard, nil)))
	b.Cleanup(func() { slog.SetDefault(previous) })
	for _, streams := range []int{1, 16, 64} {
		b.Run(fmt.Sprintf("streams-%d", streams), func(b *testing.B) {
			ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
			defer cancel()
			up := newTestFile(b, 20*1024, 17)
			down := newTestFile(b, 20*1024, 41)
			destination := startFileDestination(b, up, down, nil)
			cfg := frontend.Config{Address: "127.0.0.1"}
			listeners := startShapedProxyNetwork(b, ctx, mvpDelays(4), cfg, testEgressPool(b, egressConfig{}).openStream, nil)
			transport := httpFrontendTransport(listeners, cfg, destination.Client().Transport.(*http.Transport).TLSClientConfig.Clone())
			transport.DisableKeepAlives = true
			defer transport.CloseIdleConnections()
			client := &http.Client{Transport: transport}
			b.SetBytes(int64(streams) * (up.size + down.size))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				var workers sync.WaitGroup
				for range streams {
					workers.Add(1)
					go func() {
						defer workers.Done()
						if err := transferTestFile(ctx, client, destination.URL, up, down); err != nil {
							b.Error(err)
						}
					}()
				}
				workers.Wait()
			}
		})
	}
}
