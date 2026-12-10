package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"org.agty.multitunnel/internal/diagnostics"
	"org.agty.multitunnel/internal/logging"
	"org.agty.multitunnel/internal/protocol"
	"org.agty.multitunnel/internal/tunnel"
)

func TestServerDiagnosticsThroughRegisteredTLSTunnel(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	settings, err := (logging.Config{}).Resolve(t.TempDir(), "server")
	if err != nil {
		t.Fatal(err)
	}
	settings.MaxBytes = 256
	writeLog := func(message string) {
		t.Helper()
		previous := slog.Default()
		defer slog.SetDefault(previous)
		if code := logging.Run(settings, func() error {
			slog.Warn(message, "token", testToken)
			return nil
		}); code != 0 {
			t.Fatalf("write journal: exit %d", code)
		}
	}
	writeLog("diagnostics sample")
	egress, err := newEgressPool(egressConfig{})
	if err != nil {
		t.Fatal(err)
	}
	address, config, _ := startLoopbackServerWithDiagnostics(t, egress.openStream, newServerDiagnostics(egress, settings.Path))
	var session tunnel.ClientSession
	attach := func() (*tunnel.ClientConn, protocol.SessionID, <-chan struct{}) {
		t.Helper()
		proxy := startTestProxy(t, address, tunnel.SOCKS5, true)
		conn, err := connectTestTunnel(ctx, proxy, config)
		if err != nil {
			t.Fatal(err)
		}
		id, err := session.Register(ctx, conn, []byte(testToken))
		if err != nil {
			_ = conn.Close()
			t.Fatal(err)
		}
		done := make(chan struct{})
		go func() { defer close(done); _ = session.RunLink(ctx, conn, id) }()
		return conn, id, done
	}
	api := diagnostics.LocalAPI{Server: session.OpenDiagnostics, Ping: session.Probe, Speed: diagnostics.NewSpeedTest(session.OpenSpeedTest)}
	call := func(requestCtx context.Context, route string, status int, out any) {
		t.Helper()
		response := httptest.NewRecorder()
		api.ServeHTTP(response, httptest.NewRequest(http.MethodGet, route, nil).WithContext(requestCtx))
		if response.Code != status {
			t.Fatalf("%s: %d %s", route, response.Code, response.Body.String())
		}
		if strings.Contains(response.Body.String(), testToken) {
			t.Fatal("diagnostics disclosed the session token")
		}
		if out != nil {
			if err := json.Unmarshal(response.Body.Bytes(), out); err != nil {
				t.Fatal(err)
			}
		}
	}
	conn, id, done := attach()
	defer conn.Close()
	var state diagnostics.Snapshot
	call(ctx, "/v1/state?side=server", http.StatusOK, &state)
	if state.Side != "server" || state.System.CPUs == 0 || state.System.Kernel == "" || len(state.Connection.Tunnels) != 1 || len(state.Egress) != 1 || state.Egress[0].Connections != 0 {
		t.Fatalf("server state: %+v", state)
	}
	ping := httptest.NewRecorder()
	api.ServeHTTP(ping, httptest.NewRequest(http.MethodPost, "/v1/quality/ping", nil).WithContext(ctx))
	var quality diagnostics.PingReport
	if err := json.Unmarshal(ping.Body.Bytes(), &quality); err != nil || ping.Code != http.StatusOK || len(quality.Tunnels) != 1 || quality.Tunnels[0].Replies != 4 {
		t.Fatalf("ping result: %d %+v %v", ping.Code, quality, err)
	}
	speed := httptest.NewRecorder()
	api.ServeHTTP(speed, httptest.NewRequest(http.MethodPost, "/v1/quality/speed?bytes=65536", nil).WithContext(ctx))
	var measurement diagnostics.SpeedReport
	if err := json.Unmarshal(speed.Body.Bytes(), &measurement); err != nil || speed.Code != http.StatusOK || measurement.Download.Bytes != 65536 || measurement.Upload.Bytes != 65536 {
		t.Fatalf("speed result: %d %+v %v", speed.Code, measurement, err)
	}
	var logs logging.Page
	call(ctx, "/v1/logs?side=server&level=warn", http.StatusOK, &logs)
	if len(logs.Entries) != 1 || logs.Entries[0].Message != "diagnostics sample" || logs.Cursor == "" {
		t.Fatalf("server logs: %+v", logs)
	}
	stream, err := session.Open(ctx, echoDestination(t, ctx, 1))
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	stopStream := context.AfterFunc(ctx, func() { _ = stream.Close() })
	defer stopStream()
	if _, err := io.WriteString(stream, "ready"); err != nil {
		t.Fatal(err)
	}
	var ready [5]byte
	if _, err := io.ReadFull(stream, ready[:]); err != nil || string(ready[:]) != "ready" {
		t.Fatalf("initial application stream: %q, %v", ready, err)
	}
	_ = conn.Close()
	<-done
	payload := bytes.Repeat([]byte("application traffic\n"), 32768)
	sent := writeAndHalfClose(stream, payload)

	offline, stop := context.WithTimeout(ctx, 50*time.Millisecond)
	defer stop()
	call(offline, "/v1/state?side=server", http.StatusServiceUnavailable, nil)
	stop()
	writeLog("before rotation")
	writeLog("after rotation")
	history, err := filepath.Glob(settings.Path + ".rotated-*")
	if err != nil || len(history) == 0 {
		t.Fatalf("no rotated server log: %v", err)
	}

	reconnected, resumed, _ := attach()
	defer reconnected.Close()
	if id != resumed {
		t.Fatal("diagnostics session changed after reconnect")
	}
	call(ctx, "/v1/state?side=server", http.StatusOK, &state)
	call(ctx, "/v1/logs?side=server&level=warn&cursor="+url.QueryEscape(logs.Cursor), http.StatusOK, &logs)
	if logs.Gap || len(logs.Entries) != 2 || logs.Entries[0].Message != "before rotation" || logs.Entries[1].Message != "after rotation" {
		t.Fatalf("server logs after rotation: %+v", logs)
	}
	echo, err := io.ReadAll(stream)
	if writeErr := <-sent; err != nil || writeErr != nil || !bytes.Equal(echo, payload) {
		t.Fatalf("application transfer after reconnect: %d bytes, read %v, write %v", len(echo), err, writeErr)
	}
}
