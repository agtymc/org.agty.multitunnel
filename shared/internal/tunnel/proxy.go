package tunnel

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
)

const (
	SOCKS5 = "socks5"
	HTTP   = "http"
)

var (
	ErrProxyConnection  = errors.New("proxy connection failed")
	ErrProxyAuth        = errors.New("proxy authentication failed")
	ErrProxyDestination = errors.New("proxy rejected destination")
)

type SOCKSReplyError struct{ Code byte }

func (err *SOCKSReplyError) Error() string {
	return fmt.Sprintf("SOCKS5 destination reply %d", err.Code)
}
func (err *SOCKSReplyError) Unwrap() error { return ErrProxyDestination }

type Proxy struct {
	Type     string
	Address  string
	Login    string
	Password string
}

func DialProxy(ctx context.Context, proxy Proxy, target string) (net.Conn, error) {
	if proxy.Type != SOCKS5 && proxy.Type != HTTP {
		return nil, fmt.Errorf("unsupported proxy type")
	}
	host, port, err := SplitAddress(target)
	if err != nil {
		return nil, err
	}
	var dialer net.Dialer
	raw, err := dialer.DialContext(ctx, "tcp", proxy.Address)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrProxyConnection, err)
	}
	var conn net.Conn = raw
	err = WithDeadline(ctx, raw, func() error {
		if proxy.Type == SOCKS5 {
			return socks5Connect(raw, host, port, proxy.Login, proxy.Password)
		}
		var err error
		conn, err = httpConnect(raw, target, proxy.Login, proxy.Password)
		return err
	})
	if err != nil {
		_ = raw.Close()
		return nil, fmt.Errorf("%s CONNECT: %w", proxy.Type, err)
	}
	return conn, nil
}

// SplitAddress validates a host and numeric TCP port without resolving DNS.
func SplitAddress(address string) (string, uint16, error) {
	host, port, err := net.SplitHostPort(address)
	if err != nil || host == "" || strings.ContainsAny(host, " \t\r\n/@?#[]") {
		return "", 0, fmt.Errorf("expected a hostname or IP address and port")
	}
	n, err := strconv.ParseUint(port, 10, 16)
	if err != nil || n == 0 {
		return "", 0, fmt.Errorf("expected a TCP port in 1–65535")
	}
	return host, uint16(n), nil
}

func socks5Connect(conn net.Conn, host string, port uint16, login, password string) error {
	method := byte(0)
	if password != "" {
		method = 2
		if login == "" || len(login) > 255 || len(password) > 255 {
			return fmt.Errorf("SOCKS5 login and password must each contain 1–255 bytes")
		}
	}
	if _, err := conn.Write([]byte{5, 1, method}); err != nil {
		return fmt.Errorf("%w: %w", ErrProxyConnection, err)
	}
	var selection [2]byte
	if _, err := io.ReadFull(conn, selection[:]); err != nil {
		return fmt.Errorf("%w: %w", ErrProxyConnection, err)
	}
	if selection[0] != 5 {
		return fmt.Errorf("%w: invalid SOCKS5 negotiation response", ErrProxyConnection)
	}
	if selection != [2]byte{5, method} {
		return fmt.Errorf("%w: proxy rejected the offered authentication method", ErrProxyAuth)
	}
	if method == 2 {
		request := append([]byte{1, byte(len(login))}, login...)
		request = append(append(request, byte(len(password))), password...)
		if _, err := conn.Write(request); err != nil {
			return fmt.Errorf("%w: %w", ErrProxyConnection, err)
		}
		if _, err := io.ReadFull(conn, selection[:]); err != nil {
			return fmt.Errorf("%w: %w", ErrProxyConnection, err)
		}
		if selection != [2]byte{1, 0} {
			return fmt.Errorf("%w: proxy rejected credentials", ErrProxyAuth)
		}
	}
	request := []byte{5, 1, 0}
	ip, err := netip.ParseAddr(host)
	switch {
	case err == nil && ip.Is4():
		request = append(append(request, 1), ip.AsSlice()...)
	case err == nil && ip.Zone() == "":
		request = append(append(request, 4), ip.AsSlice()...)
	case len(host) <= 255 && !strings.Contains(host, ":"):
		request = append(append(request, 3, byte(len(host))), host...)
	default:
		return fmt.Errorf("SOCKS5 cannot encode the target address")
	}
	if _, err := conn.Write(binary.BigEndian.AppendUint16(request, port)); err != nil {
		return err
	}
	var reply [4]byte
	if _, err := io.ReadFull(conn, reply[:]); err != nil {
		return err
	}
	if reply[0] != 5 || reply[2] != 0 {
		return fmt.Errorf("%w: invalid SOCKS5 response", ErrProxyConnection)
	}
	if reply[1] != 0 {
		return &SOCKSReplyError{Code: reply[1]}
	}
	return readBoundAddress(conn, reply[3])
}

func readBoundAddress(conn net.Conn, kind byte) error {
	var addressLength int
	switch kind {
	case 1:
		addressLength = 4
	case 4:
		addressLength = 16
	case 3:
		var length [1]byte
		if _, err := io.ReadFull(conn, length[:]); err != nil {
			return err
		}
		addressLength = int(length[0])
	default:
		return fmt.Errorf("invalid SOCKS5 bound address type")
	}
	_, err := io.CopyN(io.Discard, conn, int64(addressLength+2))
	return err
}

func httpConnect(conn net.Conn, target, login, password string) (net.Conn, error) {
	request := &http.Request{
		Method: http.MethodConnect,
		URL:    &url.URL{Opaque: target},
		Host:   target,
		Header: make(http.Header),
	}
	if password != "" {
		request.SetBasicAuth(login, password)
		request.Header.Set("Proxy-Authorization", request.Header.Get("Authorization"))
		request.Header.Del("Authorization")
	}
	if err := request.Write(conn); err != nil {
		return nil, fmt.Errorf("%w: write HTTP CONNECT: %w", ErrProxyConnection, err)
	}
	reader := bufio.NewReader(io.LimitReader(conn, 64*1024))
	response, err := http.ReadResponse(reader, request)
	if err != nil {
		return nil, fmt.Errorf("%w: invalid HTTP proxy response", ErrProxyConnection)
	}
	if response.StatusCode/100 != 2 {
		cause := ErrProxyDestination
		if response.StatusCode == http.StatusProxyAuthRequired {
			cause = ErrProxyAuth
		}
		return nil, fmt.Errorf("%w: HTTP %d", cause, response.StatusCode)
	}
	return &bufferedConn{Conn: conn, reader: reader}, nil
}

type bufferedConn struct {
	net.Conn
	reader *bufio.Reader
}

func (conn *bufferedConn) Read(p []byte) (int, error) {
	if remaining := conn.reader.Buffered(); remaining > 0 {
		return conn.reader.Read(p[:min(len(p), remaining)])
	}
	return conn.Conn.Read(p)
}

func (conn *bufferedConn) CloseWrite() error {
	if socket, ok := conn.Conn.(interface{ CloseWrite() error }); ok {
		return socket.CloseWrite()
	}
	return conn.Close()
}
