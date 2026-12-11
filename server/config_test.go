package main

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestServerConfigNullAndOmittedDefaults(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.json")
	var omitted config
	cases := []struct{ name, json string }{
		{"omitted", `{"listen_address":":9000"}`},
		{"null", `{
			"listen_address":":9000",
			"token":null,
			"tls":null,
			"egress":null,
			"logging":null,
			"diagnostics":null,
			"geo_files":null,
			"block-outbound":null,
			"block-inbound":null,
			"allow-inbound":null
		}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := os.WriteFile(path, []byte(tc.json), 0o600); err != nil {
				t.Fatal(err)
			}
			cfg, err := loadConfig(path)
			if err != nil {
				t.Fatal(err)
			}
			if tc.name == "omitted" {
				omitted = cfg
			} else if !reflect.DeepEqual(cfg, omitted) {
				t.Fatal("null fields must load the same configuration as omitted fields")
			}

			pool, err := newEgressPool(cfg.Egress)
			if err != nil {
				t.Fatal(err)
			}
			if pool.mode != egressDirect || pool.selection != selectFastest || !pool.directFallback || len(pool.proxies) != 0 {
				t.Fatal("expected direct egress with default options")
			}
			direct := errors.New("direct dial")
			pool.dialDirect = func(context.Context, string, string) (net.Conn, error) { return nil, direct }
			if _, err := pool.Open(context.Background(), "destination.test:443"); !errors.Is(err, direct) {
				t.Fatalf("expected direct egress, got %v", err)
			}
			settings, err := cfg.Logging.Resolve(dir, "server")
			if err != nil {
				t.Fatal(err)
			}
			if settings.Level != slog.LevelInfo || settings.Path != filepath.Join(dir, "logs", "server.log") ||
				settings.MaxBytes != 20<<20 || settings.MaxBackups != 5 || settings.MaxAge != 7*24*time.Hour {
				t.Fatalf("unexpected logging defaults: %+v", settings)
			}
			if cfg.Diagnostics.Enabled || len(cfg.GeoFiles) != 0 {
				t.Fatal("diagnostics and GeoIP must default to disabled")
			}
			if err := runConfiguredServer(cfg, dir, pool, inboundPolicy{}, settings.Path); err == nil ||
				!strings.Contains(err.Error(), "token, tls.cert_file and tls.key_file are required") {
				t.Fatalf("missing required startup fields: %v", err)
			}
		})
	}
}

func TestServerConfigRequiresListenAddress(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.json")
	for _, raw := range []string{`{}`, `{"listen_address":null}`} {
		if err := os.WriteFile(path, []byte(raw), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := loadConfig(path); err == nil || !strings.Contains(err.Error(), "listen_address") {
			t.Fatalf("missing listen address in %s: %v", raw, err)
		}
	}
}
