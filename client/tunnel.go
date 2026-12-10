package main

import (
	"context"
	"net"
	"strconv"

	"org.agty.multitunnel/internal/tunnel"
)

type proxyType string

const (
	proxySOCKS5 proxyType = tunnel.SOCKS5
	proxyHTTP   proxyType = tunnel.HTTP
)

// tunnelDialer establishes a TCP connection through one configured proxy.
type tunnelDialer interface {
	// DialContext uses ctx for the proxy connection and handshake. On success,
	// the caller owns the connection and can use it for TLS to the server.
	DialContext(ctx context.Context, proxy tunnelConfig, serverAddress string) (net.Conn, error)
}

type configuredDialer struct{}

func (configuredDialer) DialContext(ctx context.Context, proxy tunnelConfig, serverAddress string) (net.Conn, error) {
	return tunnel.DialProxy(ctx, tunnel.Proxy{
		Type:     string(proxy.Type),
		Address:  net.JoinHostPort(proxy.Address, strconv.Itoa(int(proxy.Port))),
		Login:    proxy.Login,
		Password: proxy.Password,
	}, serverAddress)
}
