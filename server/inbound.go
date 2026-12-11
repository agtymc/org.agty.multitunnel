package main

import (
	"bytes"
	"encoding/json"
	"net"
)

type inboundConfig ipRuleConfig

func (cfg *inboundConfig) UnmarshalJSON(data []byte) error {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	var rules ipRuleConfig
	if err := decoder.Decode(&rules); err != nil {
		return err
	}
	*cfg = inboundConfig(rules)
	return nil
}

type inboundPolicy struct {
	block ipRules
	allow ipRules
}

func newInboundPolicy(block, allow inboundConfig, catalog geoCatalog) (inboundPolicy, error) {
	blocked, err := newIPRules("block-inbound", ipRuleConfig(block), catalog)
	if err != nil {
		return inboundPolicy{}, err
	}
	allowed, err := newIPRules("allow-inbound", ipRuleConfig(allow), catalog)
	if err != nil {
		return inboundPolicy{}, err
	}
	return inboundPolicy{block: blocked, allow: allowed}, nil
}

func (policy inboundPolicy) permits(remote net.Addr) bool {
	if policy.block.empty() && policy.allow.empty() {
		return true
	}
	tcp, ok := remote.(*net.TCPAddr)
	if !ok || tcp == nil {
		return false
	}
	ip := tcp.AddrPort().Addr()
	if !ip.IsValid() || policy.block.matches(ip) {
		return false
	}
	return policy.allow.empty() || policy.allow.matches(ip)
}
