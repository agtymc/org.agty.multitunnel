package diagnostics

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"testing"

	"org.agty.multitunnel/internal/logging"
)

func TestLocalSocketPermissionsAndEndpoints(t *testing.T) {
	dir, err := os.MkdirTemp("", "mt-ipc-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	path := filepath.Join(dir, "client.sock")
	stale, err := net.ListenUnix("unix", &net.UnixAddr{Name: path, Net: "unix"})
	if err != nil {
		t.Fatal(err)
	}
	stale.SetUnlinkOnClose(false)
	_ = stale.Close()
	log := filepath.Join(dir, "client.log")
	if err := os.WriteFile(log, []byte("{\"time\":\"2025-01-02T03:04:05Z\",\"level\":\"WARN\",\"msg\":\"example\",\"token\":\"must-not-return\"}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	handler := LocalAPI{Client: Provider{State: func() Snapshot { return Snapshot{Side: "client"} }, Log: log}}
	server, err := ListenLocal(context.Background(), path, handler)
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	if info, err := os.Stat(path); err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("socket permissions: %v, %v", info, err)
	}
	if duplicate, err := ListenLocal(context.Background(), path, handler); err == nil {
		_ = duplicate.Close()
		t.Fatal("the second process stole the socket")
	}
	client := LocalHTTPClient(path)
	defer client.CloseIdleConnections()
	read := func(route string, status int, out any) {
		t.Helper()
		response, err := client.Get("http://localhost" + route)
		if err != nil {
			t.Fatal(err)
		}
		defer response.Body.Close()
		if response.StatusCode != status {
			t.Fatalf("%s: status = %d, want %d", route, response.StatusCode, status)
		}
		if err := json.NewDecoder(response.Body).Decode(out); err != nil {
			t.Fatal(err)
		}
	}
	var state Snapshot
	read("/v1/state", http.StatusOK, &state)
	if state.Side != "client" {
		t.Fatal(state.Side)
	}
	var logs logging.Page
	read("/v1/logs?level=warn&limit=1", http.StatusOK, &logs)
	if len(logs.Entries) != 1 || logs.Entries[0].Message != "example" || logs.Cursor == "" {
		t.Fatalf("incorrect log result: %+v", logs)
	}
	read("/v1/logs?cursor=broken", http.StatusBadRequest, &map[string]any{})
	if err := server.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(path); !os.IsNotExist(err) {
		t.Fatalf("socket retained after shutdown: %v", err)
	}
}

func TestDiagnosticsPeerUID(t *testing.T) {
	listener, err := net.ListenUnix("unix", &net.UnixAddr{Name: filepath.Join(t.TempDir(), "peer.sock"), Net: "unix"})
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	conn, err := net.DialUnix("unix", nil, listener.Addr().(*net.UnixAddr))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	uid := uint32(os.Geteuid())
	if err := verifyPeerUID(conn, uid); err != nil {
		t.Fatal(err)
	}
	if err := verifyPeerUID(conn, uid+1); err == nil {
		t.Fatal("accepted a peer with a different UID")
	}
}
