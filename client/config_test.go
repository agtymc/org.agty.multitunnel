package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"org.agty.multitunnel/internal/diagnostics"
)

const minimalClientConfig = `{
	"server_address":"remote.test:9000",
	"socks_http_proxy":{"address":"127.0.0.1","socks5_port":1080,"http_port":8080},
	"tunnels":[{"type":"socks5","address":"127.0.0.1","port":1081}]
}`

func TestClientConfigNullAndOmittedDefaults(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.json")
	if err := os.WriteFile(path, []byte(minimalClientConfig), 0o600); err != nil {
		t.Fatal(err)
	}
	omitted, err := loadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	withNull := `{
		"server_address":"remote.test:9000",
		"socks_http_proxy":{"address":"127.0.0.1","socks5_port":1080,"http_port":8080,"login":null,"password":null},
		"tunnels":[{"type":"socks5","address":"127.0.0.1","port":1081,"login":null,"password":null}],
		"token":null,"tls":null,"diagnostics":null,"logging":null
	}`
	if err := os.WriteFile(path, []byte(withNull), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := loadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(cfg, omitted) {
		t.Fatal("null fields must load the same configuration as omitted fields")
	}
	trust, err := cfg.tlsConfig(dir)
	if err != nil {
		t.Fatal(err)
	}
	if trust.ServerName != "remote.test" || trust.RootCAs != nil {
		t.Fatal("default TLS must use server_address and system roots")
	}
	t.Setenv("XDG_RUNTIME_DIR", filepath.Join(dir, "run"))
	if path := diagnostics.SocketPath(cfg.Diagnostics.Socket, dir); path != filepath.Join(dir, "run", "multitunnel", "client.sock") {
		t.Errorf("unexpected default socket: %q", path)
	}
	settings, err := cfg.Logging.Resolve(dir, "client")
	if err != nil {
		t.Fatal(err)
	}
	if settings.Level != slog.LevelInfo || settings.Path != filepath.Join(dir, "logs", "client.log") ||
		settings.MaxBytes != 20<<20 || settings.MaxBackups != 5 || settings.MaxAge != 7*24*time.Hour {
		t.Fatalf("unexpected logging defaults: %+v", settings)
	}
	if err := runConfiguredClient(cfg, dir, settings.Path); err == nil || !strings.Contains(err.Error(), "token is required") {
		t.Fatalf("missing token at startup: %v", err)
	}
}

func TestClientConfigRequiresConnectionFields(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.json")
	for _, field := range []string{"server_address", "socks_http_proxy", "tunnels"} {
		t.Run(field, func(t *testing.T) {
			for _, null := range []bool{false, true} {
				var raw map[string]any
				if err := json.Unmarshal([]byte(minimalClientConfig), &raw); err != nil {
					t.Fatal(err)
				}
				if null {
					raw[field] = nil
				} else {
					delete(raw, field)
				}
				data, err := json.Marshal(raw)
				if err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(path, data, 0o600); err != nil {
					t.Fatal(err)
				}
				if _, err := loadConfig(path); err == nil || !strings.Contains(err.Error(), field) {
					t.Fatalf("required field %s, null=%t: %v", field, null, err)
				}
			}
		})
	}
}

func TestTLSConfigLoadsCustomCAFromConfigDirectory(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	address := server.Listener.Addr().String()
	dir := t.TempDir()
	ca := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})
	if err := os.WriteFile(filepath.Join(dir, "ca.crt"), ca, 0o600); err != nil {
		t.Fatal(err)
	}
	input := map[string]any{
		"server_address": address,
		"tls":            map[string]string{"ca_file": "ca.crt"},
		"socks_http_proxy": map[string]any{
			"address": "127.0.0.1", "socks5_port": 1080, "http_port": 8080,
		},
		"tunnels": []tunnelConfig{{Type: proxySOCKS5, Address: "127.0.0.1", Port: 1081}},
	}
	data, err := json.Marshal(input)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "client.json")
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := loadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	config, err := cfg.tlsConfig(filepath.Dir(path))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	dial := func(config *tls.Config) error {
		dialer := &tls.Dialer{NetDialer: &net.Dialer{}, Config: config}
		conn, err := dialer.DialContext(ctx, "tcp", address)
		if err == nil {
			_ = conn.Close()
		}
		return err
	}
	if err := dial(config); err != nil {
		t.Fatalf("trusted custom CA: %v", err)
	}
	wrongHost := config.Clone()
	wrongHost.ServerName = "wrong-host.test"
	var badHost x509.HostnameError
	if err := dial(wrongHost); !errors.As(err, &badHost) {
		t.Fatalf("mismatched certificate host: %v", err)
	}
	untrusted := config.Clone()
	untrusted.RootCAs = x509.NewCertPool()
	var unknown x509.UnknownAuthorityError
	if err := dial(untrusted); !errors.As(err, &unknown) {
		t.Fatalf("untrusted certificate: %v", err)
	}
}
