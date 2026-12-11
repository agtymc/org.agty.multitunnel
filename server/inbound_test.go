package main

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"
)

func TestInboundPolicyRules(t *testing.T) {
	catalog := geoCatalog{
		"CN": {prefixes: []netip.Prefix{netip.MustParsePrefix("192.0.2.0/24")}},
		"DE": {prefixes: []netip.Prefix{netip.MustParsePrefix("2001:db8:1::/48")}},
	}
	block := inboundConfig{Countries: []string{"CN"}, IPs: []string{"2001:db8:1::2"}}
	allow := inboundConfig{Countries: []string{"DE"}, IPs: []string{"198.51.100.0/24", "192.0.2.10"}}
	policy, err := newInboundPolicy(block, allow, catalog)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		addr string
		want bool
	}{
		{"192.0.2.10", false}, // Country block wins over an explicit allow.
		{"198.51.100.11", true}, {"::ffff:198.51.100.12", true},
		{"2001:db8:1::1", true}, {"2001:db8:1::2", false}, // IP block wins over a country allow.
		{"203.0.113.1", false},
	} {
		addr := &net.TCPAddr{IP: net.ParseIP(tc.addr)}
		if got := policy.permits(addr); got != tc.want {
			t.Errorf("%s: allowed = %v, want %v", tc.addr, got, tc.want)
		}
	}
	blockOnly, err := newInboundPolicy(block, inboundConfig{}, catalog)
	if err != nil {
		t.Fatal(err)
	}
	if !blockOnly.permits(&net.TCPAddr{IP: net.ParseIP("203.0.113.1")}) || blockOnly.permits(&net.TCPAddr{IP: net.ParseIP("192.0.2.20")}) {
		t.Fatal("empty allow-inbound must only apply block-inbound")
	}
	if _, err := newInboundPolicy(inboundConfig{}, inboundConfig{Countries: []string{"US"}}, catalog); err == nil {
		t.Fatal("allow-inbound accepted a missing country catalog")
	}
}

func TestInboundRulesApplyBeforeTLS(t *testing.T) {
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	policy, err := newInboundPolicy(
		inboundConfig{IPs: []string{"127.0.0.2"}},
		inboundConfig{IPs: []string{"127.0.0.1", "127.0.0.2"}}, nil,
	)
	if err != nil {
		_ = listener.Close()
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	done := make(chan error, 1)
	hello := make(chan string, 3)
	tlsConfig := &tls.Config{
		GetConfigForClient: func(ch *tls.ClientHelloInfo) (*tls.Config, error) {
			hello <- ch.Conn.RemoteAddr().(*net.TCPAddr).IP.String()
			return nil, errors.New("test handshake reached")
		},
	}
	go func() { done <- serve(ctx, listener, tlsConfig, nil, policy) }()
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	}()
	for _, ip := range []string{"127.0.0.2", "127.0.0.3", "127.0.0.1"} {
		dialer := net.Dialer{LocalAddr: &net.TCPAddr{IP: net.ParseIP(ip)}}
		raw, err := dialer.DialContext(ctx, "tcp4", listener.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		conn := tls.Client(raw, &tls.Config{ServerName: "example.test"})
		if err := conn.HandshakeContext(ctx); err == nil || ctx.Err() != nil {
			t.Fatalf("%s: expected immediate handshake failure, got %v", ip, err)
		}
		_ = raw.Close()
	}
	close(hello) // The TLS callback sends before its client receives an alert.
	var reached []string
	for ip := range hello {
		reached = append(reached, ip)
	}
	if !reflect.DeepEqual(reached, []string{"127.0.0.1"}) {
		t.Fatalf("unexpected peers reached TLS: %v", reached)
	}
}

func TestLoadDirectionRules(t *testing.T) {
	opts := filepath.Join(t.TempDir(), "config.json")
	for _, tc := range []struct {
		options string
		valid   bool
	}{
		{`"block-outbound":{"ips":["192.0.2.1"]},"block-inbound":{"countries":["CN"]},"allow-inbound":{"ips":["192.0.2.2"]}`, true},
		{`"blocking":{"ips":["192.0.2.1"]}`, true},
		{`"blocking":{},"block-outbound":{}`, false},
		{`"allow-inbound":{"domains":["example.com"]}`, false},
	} {
		if err := os.WriteFile(opts, []byte(`{"listen_address":":9000",`+tc.options+`}`), 0o600); err != nil {
			t.Fatal(err)
		}
		cfg, err := loadConfig(opts)
		if (err == nil) != tc.valid {
			t.Fatalf("%s: unexpected error %v", tc.options, err)
		}
		if tc.valid && !reflect.DeepEqual(cfg.BlockOutbound.IPs, []string{"192.0.2.1"}) {
			t.Fatalf("%s: outbound IP rule lost", tc.options)
		}
	}
}

func TestNullDirectionRules(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.json")
	raw := []byte(`{
		"listen_address": ":9000",
		"blocking": {"countries": ["CN"]},
		"block-outbound": null,
		"block-inbound": null,
		"allow-inbound": null
	}`)
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := loadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	outbound, err := newDestinationPolicy(*cfg.BlockOutbound, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := outbound.destinations(context.Background(), "example.test:443"); err != nil || !reflect.DeepEqual(got, []string{"example.test:443"}) {
		t.Fatalf("null block-outbound must disable outbound restrictions: %v, %v", got, err)
	}
	inbound, err := newInboundPolicy(cfg.BlockInbound, cfg.AllowInbound, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !inbound.permits(&net.TCPAddr{IP: net.ParseIP("203.0.113.10")}) {
		t.Fatal("null inbound rules must permit the connection")
	}
}
