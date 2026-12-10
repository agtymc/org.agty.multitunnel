package tunnel

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"fmt"
	"net"

	"org.agty.multitunnel/internal/protocol"
)

var (
	ErrAuthentication     = errors.New("server rejected the authentication token")
	ErrSessionUnavailable = errors.New("server rejected the session ID")
)

type ClientConn struct {
	*tls.Conn
	session protocol.SessionID
}

// SecureClient performs TLS with certificate verification. The caller owns raw
// and must close it if the handshake fails.
func SecureClient(ctx context.Context, raw net.Conn, config *tls.Config) (*ClientConn, error) {
	conn := tls.Client(raw, config)
	if err := WithDeadline(ctx, conn, func() error { return conn.HandshakeContext(ctx) }); err != nil {
		return nil, fmt.Errorf("TLS handshake: %w", err)
	}
	return &ClientConn{Conn: conn}, nil
}

// Register sends HELLO once and associates this connection with the returned ID.
func (conn *ClientConn) Register(ctx context.Context, session protocol.SessionID, token []byte) (protocol.SessionID, error) {
	err := WithDeadline(ctx, conn, func() error {
		request := protocol.Frame{Type: protocol.TypeHello, SessionID: session, Payload: token}
		if err := protocol.WriteFrame(conn, request); err != nil {
			return err
		}
		frame, err := protocol.ReadFrame(conn)
		if err != nil {
			return err
		}
		if frame.Type != protocol.TypeHelloAck {
			return fmt.Errorf("expected HELLO_ACK")
		}
		switch protocol.HelloStatus(frame.Payload[0]) {
		case protocol.HelloAuthFailed:
			return ErrAuthentication
		case protocol.HelloUnavailable:
			return ErrSessionUnavailable
		}
		if session != (protocol.SessionID{}) && frame.SessionID != session {
			return fmt.Errorf("HELLO_ACK returned a different session ID")
		}
		conn.session = frame.SessionID
		return nil
	})
	if err != nil {
		return protocol.SessionID{}, fmt.Errorf("register tunnel: %w", err)
	}
	return conn.session, nil
}

// Ping verifies the echoed request ID and session on this registered tunnel.
func (conn *ClientConn) Ping(ctx context.Context, id uint64) error {
	return WithDeadline(ctx, conn, func() error {
		var payload [protocol.PingPayloadSize]byte
		binary.BigEndian.PutUint64(payload[:], id)
		ping := protocol.Frame{Type: protocol.TypePing, SessionID: conn.session, Payload: payload[:]}
		if err := protocol.WriteFrame(conn, ping); err != nil {
			return err
		}
		pong, err := protocol.ReadFrame(conn)
		if err != nil {
			return err
		}
		if pong.Type != protocol.TypePong || pong.SessionID != conn.session || !bytes.Equal(pong.Payload, payload[:]) {
			return fmt.Errorf("PONG does not match the PING request")
		}
		return nil
	})
}
