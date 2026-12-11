package main

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"sync"
	"time"

	"org.agty.multitunnel/internal/protocol"
	"org.agty.multitunnel/internal/tunnel"
)

const registrationTimeout = 30 * time.Second

func serve(ctx context.Context, listener net.Listener, config *tls.Config, sessions sessionRegistrar, inbound inboundPolicy) error {
	ctx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(ctx, func() { _ = listener.Close() })
	var workers sync.WaitGroup
	defer func() {
		cancel()
		stop()
		_ = listener.Close()
		workers.Wait()
	}()
	for {
		raw, err := listener.Accept()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("accept tunnel: %w", err)
		}
		if !inbound.permits(raw.RemoteAddr()) {
			_ = raw.Close()
			continue
		}
		workers.Add(1)
		go func() {
			defer workers.Done()
			defer raw.Close()
			if err := serveTunnel(ctx, tls.Server(raw, config), sessions); err != nil && ctx.Err() == nil && !errors.Is(err, io.EOF) {
				slog.Warn("tunnel closed", "error", err)
			}
		}()
	}
}

func serveTunnel(ctx context.Context, conn *tls.Conn, sessions sessionRegistrar) error {
	var session protocol.SessionID
	var status protocol.HelloStatus
	registerCtx, cancel := context.WithTimeout(ctx, registrationTimeout)
	err := tunnel.WithDeadline(registerCtx, conn, func() error {
		if err := conn.HandshakeContext(registerCtx); err != nil {
			return fmt.Errorf("TLS handshake failed")
		}
		hello, err := protocol.ReadFrame(conn)
		if err != nil {
			return err
		}
		if hello.Type != protocol.TypeHello {
			return fmt.Errorf("expected HELLO")
		}
		session, status, err = sessions.Register(registerCtx, hello.SessionID, hello.Payload)
		if err != nil {
			return err
		}
		return protocol.WriteFrame(conn, protocol.Frame{
			Type: protocol.TypeHelloAck, SessionID: session, Payload: []byte{byte(status)},
		})
	})
	cancel()
	if session != (protocol.SessionID{}) {
		defer sessions.Release(session)
	}
	if err != nil || status != protocol.HelloSuccess {
		return err
	}
	return sessions.Streams(ctx, session).RunLink(ctx, conn, false)
}
