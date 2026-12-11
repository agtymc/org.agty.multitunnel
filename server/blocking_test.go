package main

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"reflect"
	"syscall"
	"testing"

	"org.agty.multitunnel/internal/mux"
	"org.agty.multitunnel/internal/tunnel"
)

func TestDestinationPolicyDomains(t *testing.T) {
	policy, err := newDestinationPolicy(outboundConfig{Domains: []string{"exact.test", ".com", ".my-domain.test", "пример.test"}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		host  string
		block bool
	}{
		{"EXACT.Test.", true}, {"child.exact.test", false},
		{"com", true}, {"site.com", true}, {"site.communications", false},
		{"my-domain.test", true}, {"a.b.my-domain.test", true}, {"notmy-domain.test", false},
		{"xn--e1afmkfd.test", true}, {"пример.test", true},
	} {
		t.Run(tc.host, func(t *testing.T) {
			_, err := policy.destinations(context.Background(), net.JoinHostPort(tc.host, "443"))
			if (tc.block && !errors.Is(err, errBlockedDestination)) || (!tc.block && err != nil) {
				t.Fatalf("blocked=%v, got %v", tc.block, err)
			}
		})
	}
	for _, domain := range []string{"*.example.test", "example..test", "192.0.2.1"} {
		if _, err := newDestinationPolicy(outboundConfig{Domains: []string{domain}}, nil); err == nil {
			t.Errorf("accepted invalid rule %q", domain)
		}
	}
}

func TestGeoAndIPBlockingBeforeEgress(t *testing.T) {
	dir := t.TempDir()
	first, second := filepath.Join(dir, "first.dat"), filepath.Join(dir, "second.dat")
	if err := os.WriteFile(first, geoFixture("CN", "198.51.100.0/24"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(second, geoFixture("CN", "2001:db8:1::/48"), 0o600); err != nil {
		t.Fatal(err)
	}
	catalog, err := loadGeoFiles([]geoFile{{Path: first}, {Path: second}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	policy, err := newDestinationPolicy(outboundConfig{
		Domains:      []string{".example.test"},
		ipRuleConfig: ipRuleConfig{Countries: []string{"cn"}, IPs: []string{"192.0.2.1", "2001:db8:2::/48"}},
	}, catalog)
	if err != nil {
		t.Fatal(err)
	}
	var lookups int
	policy.lookup = func(_ context.Context, _, domain string) ([]netip.Addr, error) {
		lookups++
		switch domain {
		case "mixed.test":
			return []netip.Addr{netip.MustParseAddr("203.0.113.1"), netip.MustParseAddr("198.51.100.1")}, nil
		case "allowed.test":
			return []netip.Addr{netip.MustParseAddr("2001:db8:3::1"), netip.MustParseAddr("203.0.113.1")}, nil
		default:
			return nil, &net.DNSError{Name: domain, Err: "no DNS records"}
		}
	}
	pool := testEgressPool(t, egressConfig{Mode: egressViaProxy, Proxies: []egressProxy{
		{ID: "socks", Type: tunnel.SOCKS5, Address: "127.0.0.1:9"},
		{ID: "http", Type: tunnel.HTTP, Address: "127.0.0.1:8"},
	}})
	pool.policy = policy
	var direct []string
	proxied := make(map[string][]string)
	pool.dialDirect = func(_ context.Context, _, target string) (net.Conn, error) {
		direct = append(direct, target)
		return nil, syscall.ECONNREFUSED
	}
	pool.dialProxy = func(_ context.Context, proxy tunnel.Proxy, target string) (net.Conn, error) {
		proxied[proxy.Type] = append(proxied[proxy.Type], target)
		return nil, tunnel.ErrProxyDestination
	}
	for _, target := range []string{"member.example.test:443", "192.0.2.1:443", "[::ffff:192.0.2.1]:443",
		"198.51.100.1:443", "[2001:db8:1::1]:443", "[2001:db8:2::1]:443", "mixed.test:443"} {
		_, err := pool.openStream(context.Background(), target)
		var denied *mux.OpenError
		if !errors.As(err, &denied) || denied.Status != mux.OpenForbidden {
			t.Errorf("%s: got %v, expected forbidden", target, err)
		}
	}
	if len(proxied)+len(direct) != 0 || lookups != 1 {
		t.Fatalf("blocked destinations caused egress connections or extra DNS: %v %v %d", proxied, direct, lookups)
	}
	_, _ = pool.openStream(context.Background(), "missing.test:443")
	if len(proxied)+len(direct) != 0 {
		t.Fatal("DNS failure reached egress")
	}
	_, _ = pool.openStream(context.Background(), "allowed.test:443")
	expected := []string{"[2001:db8:3::1]:443", "203.0.113.1:443"}
	if !reflect.DeepEqual(proxied[tunnel.SOCKS5], expected) || !reflect.DeepEqual(proxied[tunnel.HTTP], expected) ||
		!reflect.DeepEqual(direct, expected) || lookups != 3 {
		t.Fatalf("expected the same vetted addresses via both proxy types and direct fallback: %v %v, DNS lookups %d", proxied, direct, lookups)
	}
}
