package mux

import (
	"context"
	"encoding/binary"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"org.agty.multitunnel/internal/protocol"
)

func TestReassembleDuplicatesAndEarlyFIN(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	session := NewSession(ctx, protocol.SessionID{1}, nil)
	stream := newStream(session, 1, false, false)
	for _, frame := range []protocol.Frame{
		{Type: protocol.TypeData, Sequence: 2, Payload: []byte("second")},
		{Type: protocol.TypeFin, Sequence: 2},
		{Type: protocol.TypeData, Sequence: 2, Payload: []byte("second")},
		{Type: protocol.TypeData, Sequence: 1, Payload: []byte("first ")},
	} {
		stream.receive(frame)
	}
	data, err := io.ReadAll(stream)
	if err != nil || string(data) != "first second" {
		t.Fatalf("read %q, error %v", data, err)
	}
}

func TestRetransmitLostDataAndACK(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	client := NewSession(ctx, protocol.SessionID{1}, nil)
	app, target := net.Pipe()
	defer app.Close()
	defer target.Close()
	_ = app.SetDeadline(time.Now().Add(8 * time.Second))
	server := NewSession(ctx, protocol.SessionID{1}, func(context.Context, string) (net.Conn, error) { return target, nil })
	left, right := net.Pipe()
	dataLoss := &dropFrameConn{Conn: left, typ: protocol.TypeData}
	ackLoss := &dropFrameConn{Conn: right, typ: protocol.TypeAck, ignoreWindow: true}
	go func() { _ = client.RunLink(ctx, dataLoss, false) }()
	go func() { _ = server.RunLink(ctx, ackLoss, false) }()
	stream, err := client.Open(ctx, "localhost:1234")
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	if _, err := io.WriteString(stream, "expected"); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, len("expected"))
	if _, err := io.ReadFull(app, buf); err != nil || string(buf) != "expected" {
		t.Fatalf("recovered data %q, error %v", buf, err)
	}
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for {
		stream.mu.Lock()
		pending := len(stream.pending)
		stream.mu.Unlock()
		if pending == 0 {
			break
		}
		select {
		case <-ticker.C:
		case <-ctx.Done():
			t.Fatal("lost ACK was not replaced by an ACK for the duplicate")
		}
	}
	if _, err := io.WriteString(stream, "after"); err != nil {
		t.Fatal(err)
	}
	buf = make([]byte, len("after"))
	if _, err := io.ReadFull(app, buf); err != nil || string(buf) != "after" {
		t.Fatalf("subsequent data %q, error %v", buf, err)
	}
	if !dataLoss.dropped.Load() || !ackLoss.dropped.Load() {
		t.Fatal("the intended frames were not dropped")
	}
}

type dropFrameConn struct {
	net.Conn
	typ          protocol.FrameType
	dropped      atomic.Bool
	skipBytes    int
	ignoreWindow bool
}

func (conn *dropFrameConn) Write(data []byte) (int, error) {
	if conn.skipBytes > 0 {
		conn.skipBytes -= len(data)
		return len(data), nil
	}
	if len(data) == protocol.HeaderSize && string(data[:4]) == protocol.Magic {
		typ := protocol.FrameType(data[5])
		if (typ == conn.typ && conn.dropped.CompareAndSwap(false, true)) || (conn.ignoreWindow && typ == protocol.TypeWindowUpdate) {
			conn.skipBytes = int(binary.BigEndian.Uint32(data[36:]))
			return len(data), nil
		}
	}
	return conn.Conn.Write(data)
}

func TestACKDoesNotReturnWindowCredit(t *testing.T) {
	session := NewSession(context.Background(), protocol.SessionID{1}, nil)
	defer session.Close()
	stream := newStream(session, 1, false, false)
	stream.sentBytes, stream.sentSeq = 10, 1
	stream.pending[1] = outbound{payload: make([]byte, 10)}
	stream.receive(protocol.Frame{Type: protocol.TypeAck, Sequence: 1})
	if len(stream.pending) != 0 || stream.creditedBytes != 0 {
		t.Fatalf("ACK left %d pending frames and gave %d credits", len(stream.pending), stream.creditedBytes)
	}
	window := protocol.Frame{Type: protocol.TypeWindowUpdate, Sequence: 1, Payload: binary.BigEndian.AppendUint64(nil, 10)}
	stream.receive(window)
	stream.receive(window)
	if stream.creditedBytes != 10 {
		t.Fatalf("repeated window update gave %d credits, want 10", stream.creditedBytes)
	}
}
