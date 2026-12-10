package mux

import (
	"context"
	"encoding/binary"
	"errors"
	"net"
	"testing"
	"time"

	"org.agty.multitunnel/internal/protocol"
)

func TestHeartbeatAllowsPongAfterPingInterval(t *testing.T) {
	const interval = 30 * time.Millisecond
	const timeout = 400 * time.Millisecond
	conn, peer := net.Pipe()
	defer peer.Close()
	if err := peer.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}
	session := NewSession(context.Background(), protocol.SessionID{1}, nil)
	defer session.Close()
	l := &link{conn: conn, gate: make(chan struct{}, 1), dead: make(chan struct{})}
	defer l.close()
	done := make(chan error, 1)
	go func() { done <- session.heartbeat(l, interval, timeout) }()

	readPing := func(want uint64) {
		t.Helper()
		frame, err := protocol.ReadFrame(peer)
		if err != nil || frame.Type != protocol.TypePing || binary.BigEndian.Uint64(frame.Payload) != want {
			t.Fatalf("expected PING %d: type %v, error %v", want, frame.Type, err)
		}
	}
	readPing(1)
	timer := time.NewTimer(2 * interval)
	defer timer.Stop()
	select {
	case <-timer.C:
		l.receivedPong(binary.BigEndian.AppendUint64(nil, 1))
	case err := <-done:
		t.Fatalf("closed before the PONG deadline: %v", err)
	}
	readPing(2)
	select {
	case err := <-done:
		if !errors.Is(err, errPongTimeout) {
			t.Fatalf("unanswered PING: got %v, want PONG timeout", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("heartbeat did not time out")
	}
}
