package main

import (
	"fmt"
	"net/netip"
	"strings"
)

type ipRuleConfig struct {
	Countries []string `json:"countries"`
	IPs       []string `json:"ips"`
}

type ipRules struct {
	prefixes map[netip.Prefix]struct{}
	masks    []int
}

func newIPRules(section string, cfg ipRuleConfig, catalog geoCatalog) (ipRules, error) {
	rules := ipRules{prefixes: make(map[netip.Prefix]struct{})}
	for i, entry := range cfg.IPs {
		prefix, err := parseIPRule(strings.TrimSpace(entry))
		if err != nil {
			return ipRules{}, fmt.Errorf("%s.ips[%d]: %w", section, i, err)
		}
		rules.add(prefix)
	}
	if err := addCountries(catalog, cfg.Countries, rules.add); err != nil {
		return ipRules{}, fmt.Errorf("%s: %w", section, err)
	}
	return rules, nil
}

func parseIPRule(value string) (netip.Prefix, error) {
	if addr, err := netip.ParseAddr(value); err == nil && addr.Zone() == "" {
		return netip.PrefixFrom(addr, addr.BitLen()), nil
	}
	if prefix, err := netip.ParsePrefix(value); err == nil {
		return prefix, nil
	}
	return netip.Prefix{}, fmt.Errorf("expected an IP address or CIDR")
}

func (rules *ipRules) add(prefix netip.Prefix) {
	addr, bits := prefix.Addr(), prefix.Bits()
	if addr.Is4In6() && bits >= 96 {
		addr, bits = addr.Unmap(), bits-96
	}
	prefix = netip.PrefixFrom(addr, bits).Masked()
	rules.prefixes[prefix] = struct{}{}
	for _, existing := range rules.masks {
		if existing == bits {
			return
		}
	}
	rules.masks = append(rules.masks, bits)
}

func (rules ipRules) matches(addr netip.Addr) bool {
	addr = addr.WithZone("").Unmap()
	for _, mask := range rules.masks {
		if _, matched := rules.prefixes[netip.PrefixFrom(addr, mask).Masked()]; matched {
			return true
		}
	}
	return false
}

func (rules ipRules) empty() bool {
	return len(rules.prefixes) == 0
}
