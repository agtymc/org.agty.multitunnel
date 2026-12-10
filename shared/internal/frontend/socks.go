package frontend

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"strconv"
	"time"

	"org.agty.multitunnel/internal/mux"
)

func handleSOCKS5(ctx context.Context, conn net.Conn, cfg Config, open openStream) {
	_ = conn.SetDeadline(time.Now().Add(localHandshakeTimeout))
	if !socksAuthenticate(conn, cfg) {
		return
	}
	target, status := socksTarget(conn)
	if status != 0 {
		_ = socksReply(conn, status)
		return
	}
	openCtx, cancel := context.WithTimeout(ctx, localOpenTimeout)
	stream, err := open(openCtx, target)
	cancel()
	_ = conn.SetWriteDeadline(time.Now().Add(localHandshakeTimeout))
	if err != nil {
		_ = socksReply(conn, byte(streamStatus(err)))
		return
	}
	if err := socksReply(conn, 0); err != nil {
		_ = stream.Close()
		return
	}
	_ = conn.SetDeadline(time.Time{})
	_ = mux.Relay(stream, conn)
}

func socksAuthenticate(conn net.Conn, cfg Config) bool {
	var greeting [2]byte
	if _, err := io.ReadFull(conn, greeting[:]); err != nil || greeting[0] != 5 || greeting[1] == 0 {
		return false
	}
	methods := make([]byte, int(greeting[1]))
	if _, err := io.ReadFull(conn, methods); err != nil {
		return false
	}
	method := byte(0)
	if cfg.Password != "" {
		method = 2
	}
	if bytes.IndexByte(methods, method) < 0 {
		_, _ = conn.Write([]byte{5, 0xff})
		return false
	}
	if _, err := conn.Write([]byte{5, method}); err != nil {
		return false
	}
	if method == 0 {
		return true
	}
	var version [1]byte
	if _, err := io.ReadFull(conn, version[:]); err != nil || version[0] != 1 {
		return false
	}
	login, loginErr := socksString(conn)
	password, passwordErr := "", loginErr
	if loginErr == nil {
		password, passwordErr = socksString(conn)
	}
	ok := passwordErr == nil && credentialsMatch(login, password, cfg)
	status := byte(1)
	if ok {
		status = 0
	}
	_, err := conn.Write([]byte{1, status})
	return ok && err == nil
}

func socksString(conn io.Reader) (string, error) {
	var size [1]byte
	if _, err := io.ReadFull(conn, size[:]); err != nil {
		return "", err
	}
	if size[0] == 0 {
		return "", errors.New("empty SOCKS5 string")
	}
	value := make([]byte, int(size[0]))
	_, err := io.ReadFull(conn, value)
	return string(value), err
}

func socksTarget(conn io.Reader) (string, byte) {
	var header [4]byte
	if _, err := io.ReadFull(conn, header[:]); err != nil || header[0] != 5 || header[2] != 0 {
		return "", byte(mux.OpenFailed)
	}
	if header[1] != 1 {
		return "", 7 // Command not supported.
	}
	var host string
	if header[3] == 3 {
		var err error
		host, err = socksString(conn)
		if err != nil {
			return "", byte(mux.OpenBadAddress)
		}
	} else {
		var size int
		switch header[3] {
		case 1:
			size = net.IPv4len
		case 4:
			size = net.IPv6len
		default:
			return "", byte(mux.OpenBadAddress)
		}
		ip := make(net.IP, size)
		if _, err := io.ReadFull(conn, ip); err != nil {
			return "", byte(mux.OpenBadAddress)
		}
		host = ip.String()
	}
	var port [2]byte
	if _, err := io.ReadFull(conn, port[:]); err != nil || binary.BigEndian.Uint16(port[:]) == 0 {
		return "", byte(mux.OpenBadAddress)
	}
	return net.JoinHostPort(host, strconv.Itoa(int(binary.BigEndian.Uint16(port[:])))), 0
}

func socksReply(conn io.Writer, status byte) error {
	_, err := conn.Write([]byte{5, status, 0, 1, 0, 0, 0, 0, 0, 0})
	return err
}
