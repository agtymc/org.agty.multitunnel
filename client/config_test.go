package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"
)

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
