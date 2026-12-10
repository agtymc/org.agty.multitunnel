package main

import (
	"context"
	"net"
)

type proxyType string

const (
	proxySOCKS5 proxyType = "socks5"
	proxyHTTP   proxyType = "http"
)

// tunnelDialer establishes a TCP connection through one configured proxy.
type tunnelDialer interface {
	// DialContext uses ctx for the proxy connection and handshake. On success,
	// the caller owns the connection and can use it for TLS to the server.
	DialContext(ctx context.Context, proxy tunnelConfig, serverAddress string) (net.Conn, error)
}
