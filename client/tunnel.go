package main

import (
	"context"
	"net"
	"strconv"

	"org.agty.multitunnel/internal/tunnel"
)

type proxyType string

const (
	proxySOCKS5  proxyType = tunnel.SOCKS5
	proxyHTTP    proxyType = tunnel.HTTP
	directTunnel proxyType = "direct"
)

func (cfg config) tunnelCount() int {
	if cfg.Tunnels == nil {
		return cfg.DirectTunnels
	}
	return len(cfg.Tunnels)
}

func (cfg config) tunnelAt(index int) tunnelConfig {
	if cfg.Tunnels == nil {
		return tunnelConfig{Type: directTunnel}
	}
	return cfg.Tunnels[index]
}

// tunnelDialer establishes the TCP connection used for one tunnel.
type tunnelDialer interface {
	// DialContext uses ctx for dialing and any proxy handshake. On success,
	// the caller owns the connection and can use it for TLS to the server.
	DialContext(ctx context.Context, proxy tunnelConfig, serverAddress string) (net.Conn, error)
}

type configuredDialer struct{ direct net.Dialer }

func (dialer configuredDialer) DialContext(ctx context.Context, proxy tunnelConfig, serverAddress string) (net.Conn, error) {
	if proxy.Type == directTunnel {
		return dialer.direct.DialContext(ctx, "tcp", serverAddress)
	}
	return tunnel.DialProxy(ctx, tunnel.Proxy{
		Type:     string(proxy.Type),
		Address:  net.JoinHostPort(proxy.Address, strconv.Itoa(int(proxy.Port))),
		Login:    proxy.Login,
		Password: proxy.Password,
	}, serverAddress)
}
