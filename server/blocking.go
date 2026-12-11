package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"strconv"
	"strings"

	"golang.org/x/net/idna"

	"org.agty.multitunnel/internal/tunnel"
)

var errBlockedDestination = errors.New("destination blocked")

type outboundConfig struct {
	ipRuleConfig
	Domains []string `json:"domains"`
}

type destinationPolicy struct {
	exact, suffix map[string]struct{}
	ips           ipRules
	lookup        func(context.Context, string, string) ([]netip.Addr, error)
}

func newDestinationPolicy(cfg outboundConfig, catalog geoCatalog) (destinationPolicy, error) {
	ips, err := newIPRules("block-outbound", cfg.ipRuleConfig, catalog)
	if err != nil {
		return destinationPolicy{}, err
	}
	policy := destinationPolicy{
		exact: make(map[string]struct{}), suffix: make(map[string]struct{}),
		ips: ips, lookup: net.DefaultResolver.LookupNetIP,
	}
	for i, entry := range cfg.Domains {
		value := strings.TrimSpace(entry)
		suffix := strings.HasPrefix(value, ".")
		domain, err := canonicalDomain(strings.TrimPrefix(value, "."))
		if err != nil {
			return destinationPolicy{}, fmt.Errorf("block-outbound.domains[%d]: %w", i, err)
		}
		if suffix {
			policy.suffix[domain] = struct{}{}
		} else {
			policy.exact[domain] = struct{}{}
		}
	}
	return policy, nil
}

func canonicalDomain(domain string) (string, error) {
	domain, err := idna.Lookup.ToASCII(domain)
	domain = strings.TrimSuffix(strings.ToLower(domain), ".")
	if err != nil || len(domain) == 0 || len(domain) > 253 {
		return "", fmt.Errorf("invalid domain name")
	}
	if _, err := netip.ParseAddr(domain); err == nil {
		return "", fmt.Errorf("IP addresses belong in block-outbound.ips")
	}
	for _, label := range strings.Split(domain, ".") {
		if len(label) == 0 || len(label) > 63 {
			return "", fmt.Errorf("invalid DNS label")
		}
	}
	return domain, nil
}

func (policy destinationPolicy) blocksDomain(domain string) bool {
	if _, blocked := policy.exact[domain]; blocked {
		return true
	}
	for {
		if _, blocked := policy.suffix[domain]; blocked {
			return true
		}
		_, next, ok := strings.Cut(domain, ".")
		if !ok {
			return false
		}
		domain = next
	}
}

func (policy destinationPolicy) destinations(ctx context.Context, target string) ([]string, error) {
	host, port, err := tunnel.SplitAddress(target)
	if err != nil {
		return nil, fmt.Errorf("invalid destination: %w", err)
	}
	if len(policy.exact)+len(policy.suffix) == 0 && policy.ips.empty() {
		return []string{target}, nil
	}
	if addr, err := netip.ParseAddr(host); err == nil {
		if policy.ips.matches(addr) {
			return nil, errBlockedDestination
		}
		return []string{target}, nil
	}
	domain, err := canonicalDomain(host)
	if err != nil {
		return nil, &net.DNSError{Err: err.Error(), Name: host}
	}
	if policy.blocksDomain(domain) {
		return nil, errBlockedDestination
	}
	portString := strconv.Itoa(int(port))
	if strings.HasSuffix(host, ".") {
		domain += "."
	}
	if policy.ips.empty() {
		return []string{net.JoinHostPort(domain, portString)}, nil
	}
	// Pin the checked DNS answers so direct and SOCKS5 egress cannot resolve
	// the same hostname again and connect to a different address.
	addresses, err := policy.lookup(ctx, "ip", domain)
	if err != nil {
		return nil, err
	}
	if len(addresses) == 0 {
		return nil, &net.DNSError{Err: "no IP addresses", Name: domain}
	}
	targets := make([]string, 0, len(addresses))
	seen := make(map[netip.Addr]struct{}, len(addresses))
	for _, addr := range addresses {
		if policy.ips.matches(addr) {
			return nil, errBlockedDestination
		}
		addr = addr.Unmap()
		if _, exists := seen[addr]; !exists {
			targets = append(targets, net.JoinHostPort(addr.String(), portString))
			seen[addr] = struct{}{}
		}
	}
	return targets, nil
}
