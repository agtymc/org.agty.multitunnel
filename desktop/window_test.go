package main

import (
	"context"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"fyne.io/fyne/v2"
	fynetest "fyne.io/fyne/v2/test"

	"org.agty.multitunnel/internal/diagnostics"
	"org.agty.multitunnel/internal/logging"
	"org.agty.multitunnel/internal/mux"
)

func TestLoadConfig(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.json")
	for _, tc := range []struct {
		json, socket string
		interval     int
		invalid      bool
	}{
		{json: "{}", socket: diagnostics.SocketPath("", dir), interval: 5},
		{json: `{"diagnostics":{"socket":"local/client.sock"},"refresh_seconds":2}`, socket: filepath.Join(dir, "local/client.sock"), interval: 2},
		{json: "null", invalid: true},
		{json: `{"refresh_seconds":1}`, invalid: true},
	} {
		if err := os.WriteFile(path, []byte(tc.json), 0o600); err != nil {
			t.Fatal(err)
		}
		cfg, err := loadConfig(path)
		if (err != nil) != tc.invalid || cfg.Diagnostics.Socket != tc.socket || cfg.RefreshSeconds != tc.interval {
			t.Fatalf("config %s: %+v, %v", tc.json, cfg, err)
		}
	}
}

func TestDesktopDiagnosticsWindow(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	now := time.Now().UTC()
	serverOnline := atomic.Bool{}
	serverOnline.Store(true)
	logPath := filepath.Join(t.TempDir(), "client.log")
	file, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range []logging.Entry{
		{Time: now, Level: "INFO", Component: "client", Message: "ready"},
		{Time: now, Level: "WARN", Component: "client", Message: "retrying"},
	} {
		if err := json.NewEncoder(file).Encode(entry); err != nil {
			_ = file.Close()
			t.Fatal(err)
		}
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}

	local := diagnostics.LocalAPI{
		Client: diagnostics.Provider{Log: logPath, State: func() diagnostics.Snapshot {
			return diagnostics.Snapshot{Side: "client", System: diagnostics.System{At: now, Host: "client-test"}}
		}},
		Ping: func(context.Context) ([]mux.PingStats, error) {
			return []mux.PingStats{{Tunnel: "1", Sent: 4, Replies: 4}}, nil
		},
	}
	speedStarted := make(chan struct{})
	speedStopped := make(chan struct{})
	var speedRequests atomic.Int32
	scanStarted := make(chan struct{})
	continueScan := make(chan struct{})
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/quality/speed" {
			if r.URL.Query().Get("bytes") != "524288" {
				http.Error(w, "unexpected size", http.StatusBadRequest)
				return
			}
			if speedRequests.Add(1) == 1 {
				_ = json.NewEncoder(w).Encode(diagnostics.SpeedReport{
					At:       now,
					Download: diagnostics.SpeedSample{Bytes: 524288, Megabits: 8.0, Milliseconds: 524},
					Upload:   diagnostics.SpeedSample{Bytes: 524288, Megabits: 4.0, Milliseconds: 1048},
				})
				return
			}
			close(speedStarted)
			<-r.Context().Done()
			close(speedStopped)
			return
		}
		if r.URL.Query().Get("side") == "server" && serverOnline.Load() {
			if r.URL.Path == "/v1/state" {
				_ = json.NewEncoder(w).Encode(diagnostics.Snapshot{Side: "server", System: diagnostics.System{At: now, Host: "remote-test"}})
			} else {
				page := logging.Page{Cursor: "tail"}
				switch r.URL.Query().Get("cursor") {
				case "":
					page.Cursor = "after-empty-page"
				case "after-empty-page":
					close(scanStarted)
					select {
					case <-continueScan:
					case <-r.Context().Done():
						return
					}
					page.Entries = []logging.Entry{{Time: now, Level: "WARN", Message: "remote entry"}}
				}
				_ = json.NewEncoder(w).Encode(page)
			}
			return
		}
		local.ServeHTTP(w, r)
	})
	socket := filepath.Join(t.TempDir(), "private", "client.sock")
	server, err := diagnostics.ListenLocal(ctx, socket, handler)
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	client := diagnosticsClient{http: diagnostics.LocalHTTPClient(socket)}
	defer client.http.CloseIdleConnections()

	app := fynetest.NewApp()
	defer app.Quit()
	// Fyne's test driver runs Do callbacks on the calling goroutine.
	var uiMu sync.Mutex
	dispatch := func(action func()) {
		uiMu.Lock()
		defer uiMu.Unlock()
		action()
	}
	ui := newDesktop(client, time.Hour, dispatch)
	if ui.journal.source.PlaceHolder != "Выберите источник" || ui.journal.level.PlaceHolder != "Выберите уровень" ||
		ui.journal.when.PlaceHolder != "Выберите период" || ui.quality.size.PlaceHolder != "Выберите объём" {
		t.Fatal("desktop menus must supply their own placeholders")
	}
	window := fynetest.NewWindow(ui.content())
	window.Resize(fyne.NewSize(960, 680))
	defer dispatch(func() {
		ui.close()
		window.Close()
	})

	ui.start()
	waitUI(t, dispatch, "both system snapshots", func() bool {
		return strings.Contains(ui.client.system.Text, "client-test") && strings.Contains(ui.server.system.Text, "remote-test")
	})
	serverOnline.Store(false)
	dispatch(ui.refreshState)
	waitUI(t, dispatch, "stale server snapshot", func() bool {
		return strings.Contains(ui.server.status.Text, "Последний снимок") && strings.Contains(ui.server.system.Text, "remote-test")
	})

	dispatch(func() { ui.tabs.SelectIndex(1) })
	waitUI(t, dispatch, "local journal", func() bool { return len(ui.journal.entries) == 2 })
	dispatch(func() { ui.journal.level.SetSelected("WARN") })
	waitUI(t, dispatch, "filtered journal", func() bool {
		return len(ui.journal.entries) == 1 && ui.journal.entries[0].Message == "retrying"
	})
	serverOnline.Store(true)
	dispatch(ui.refreshState)
	waitUI(t, dispatch, "server snapshot after reconnect", func() bool {
		return strings.HasPrefix(ui.server.status.Text, "На связи")
	})
	dispatch(func() { ui.journal.source.SetSelected("Удаленный сервер") })
	select {
	case <-scanStarted:
	case <-time.After(4 * time.Second):
		t.Fatal("journal stopped at an empty page with a new cursor")
	}
	dispatch(func() {
		if ui.journal.status.Text != "Загрузка…" {
			t.Errorf("incomplete scan: %s", ui.journal.status.Text)
		}
	})
	close(continueScan)
	waitUI(t, dispatch, "remote journal", func() bool {
		return ui.journal.cancel == nil && len(ui.journal.entries) == 1 && ui.journal.entries[0].Message == "remote entry"
	})
	dispatch(func() {
		panel := ui.journal
		panel.rows.Select(0)
		if !strings.Contains(panel.detail.Text, "remote entry") {
			t.Error("selected entry details missing")
		}
		panel.apply(now.Add(time.Second), logging.Page{}, true)
		if len(panel.entries) != 0 || panel.detail.Text != selectJournalEntry {
			t.Errorf("expired selection still visible: %s", panel.detail.Text)
		}
		panel.apply(time.Time{}, logging.Page{Entries: make([]logging.Entry, journalCapacity)}, true)
		panel.rows.Select(0)
		panel.apply(time.Time{}, logging.Page{Entries: []logging.Entry{{Message: "newest"}}}, true)
		if len(panel.entries) != journalCapacity || panel.detail.Text != selectJournalEntry {
			t.Errorf("evicted selection still visible: %s", panel.detail.Text)
		}
	})

	dispatch(func() {
		ui.tabs.SelectIndex(2)
		fynetest.Tap(ui.quality.ping)
	})
	waitUI(t, dispatch, "rendered ping report", func() bool {
		return strings.Contains(ui.quality.delay.Text, "ответы 4/4")
	})
	dispatch(func() { fynetest.Tap(ui.quality.speed) })
	waitUI(t, dispatch, "rendered speed report", func() bool {
		return strings.Contains(ui.quality.bandwidth.Text, "Загрузка: 8.00 Мбит/с") &&
			strings.Contains(ui.quality.bandwidth.Text, "Отдача: 4.00 Мбит/с")
	})
	dispatch(func() { fynetest.Tap(ui.quality.speed) })
	select {
	case <-speedStarted:
	case <-time.After(3 * time.Second):
		t.Fatal("speed request did not reach local socket")
	}
	dispatch(func() { fynetest.Tap(ui.quality.stop) })
	select {
	case <-speedStopped:
	case <-time.After(3 * time.Second):
		t.Fatal("HTTP speed request was not cancelled")
	}
	waitUI(t, dispatch, "cancel status", func() bool { return ui.quality.status.Text == "Проверка отменена" })
}

func waitUI(t *testing.T, dispatch func(func()), reason string, ready func() bool) {
	t.Helper()
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		var ok bool
		dispatch(func() { ok = ready() })
		if ok {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", reason)
}

func TestServerTunnelIDAfterDisconnect(t *testing.T) {
	snapshot := diagnostics.Snapshot{Side: "server", Connection: mux.Snapshot{Tunnels: []mux.LinkState{{ID: "2"}}}}
	if summary := transportSummary(snapshot); !strings.Contains(summary, "#2 ") || strings.Contains(summary, "#1 ") {
		t.Errorf("unexpected surviving tunnel ID: %s", summary)
	}
}
