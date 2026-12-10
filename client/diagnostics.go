package main

import (
	"sync"
	"time"

	"org.agty.multitunnel/internal/diagnostics"
	"org.agty.multitunnel/internal/tunnel"
)

type clientState struct {
	system  *diagnostics.Sampler
	session tunnel.ClientSession
	mu      sync.Mutex
	tunnels []diagnostics.TunnelState
	seen    []bool
}

func newClientState(cfg config) *clientState {
	state := &clientState{system: diagnostics.NewSampler(), tunnels: make([]diagnostics.TunnelState, len(cfg.Tunnels)), seen: make([]bool, len(cfg.Tunnels))}
	now := time.Now().UTC()
	for i, proxy := range cfg.Tunnels {
		state.tunnels[i] = diagnostics.TunnelState{Index: i + 1, Type: string(proxy.Type), State: "waiting", Since: now}
	}
	return state
}

func (state *clientState) set(index int, value string) {
	state.mu.Lock()
	defer state.mu.Unlock()
	t := &state.tunnels[index-1]
	if t.State == value {
		return
	}
	t.State, t.Since = value, time.Now().UTC()
	if value == "registered" {
		if state.seen[index-1] {
			t.Reconnects++
		}
		state.seen[index-1] = true
	}
}

func (state *clientState) snapshot() diagnostics.Snapshot {
	state.mu.Lock()
	tunnels := append([]diagnostics.TunnelState(nil), state.tunnels...)
	state.mu.Unlock()
	return diagnostics.Snapshot{Side: "client", System: state.system.Sample(), Connection: state.session.Snapshot(), Configured: tunnels}
}
