// Package mux carries independent TCP streams over the tunnels of a session.
package mux

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"time"

	"org.agty.multitunnel/internal/protocol"
)

const (
	maxStreams         = 128
	replayWindow       = 4096
	maxDestination     = 1024
	readTimeout        = 35 * time.Second
	writeTimeout       = 10 * time.Second
	pingInterval       = 10 * time.Second
	retransmitInterval = time.Second
	RecoveryTimeout    = 30 * time.Second
)

var (
	ErrClosed   = errors.New("session closed")
	ErrReset    = errors.New("stream reset")
	errLinkBusy = errors.New("no link currently available for retransmission")
)

type OpenStatus byte

const (
	OpenOK          OpenStatus = 0
	OpenFailed      OpenStatus = 1
	OpenForbidden   OpenStatus = 2
	OpenNetworkDown OpenStatus = 3
	OpenHostDown    OpenStatus = 4
	OpenRefused     OpenStatus = 5
	OpenTimeout     OpenStatus = 6
	OpenBadAddress  OpenStatus = 8
)

type OpenError struct{ Status OpenStatus }

func (err *OpenError) Error() string {
	return fmt.Sprintf("destination open failed (status %d)", err.Status)
}

type Opener func(context.Context, string) (net.Conn, error)

type terminal struct {
	id         uint32
	frame      protocol.Frame
	retryUntil time.Time
}

type Session struct {
	id     protocol.SessionID
	open   Opener
	ctx    context.Context
	cancel context.CancelFunc

	mu       sync.Mutex
	changed  chan struct{}
	links    []*link
	nextLink int
	streams  map[uint32]*Stream
	nextID   uint32
	highest  uint32
	retired  [replayWindow]terminal
	replies  chan protocol.Frame
}

type link struct {
	conn net.Conn
	gate chan struct{}
	pong chan uint64
	dead chan struct{}
	once sync.Once
	// Scheduling fields are protected by Session.mu.
	weight   int
	inFlight int
	rate     float64
	rtt      time.Duration
}

func NewSession(parent context.Context, id protocol.SessionID, open Opener) *Session {
	ctx, cancel := context.WithCancel(parent)
	s := &Session{id: id, open: open, ctx: ctx, cancel: cancel, changed: make(chan struct{}), streams: make(map[uint32]*Stream), replies: make(chan protocol.Frame, 256)}
	go func() {
		ticker := time.NewTicker(retransmitInterval)
		defer ticker.Stop()
		for {
			select {
			case frame := <-s.replies:
				s.reply(frame)
			case now := <-ticker.C:
				s.retransmitResets(now)
			case <-ctx.Done():
				return
			}
		}
	}()
	return s
}

func (s *Session) Close() { s.cancel() }

func (s *Session) notifyLocked() {
	close(s.changed)
	s.changed = make(chan struct{})
}

// RunLink handles a TLS connection already registered with HELLO. The caller
// retains ownership of the session while individual links can come and go.
func (s *Session) RunLink(ctx context.Context, conn net.Conn, heartbeat bool) error {
	l := &link{conn: conn, gate: make(chan struct{}, 1), pong: make(chan uint64, 1), dead: make(chan struct{})}
	stop := context.AfterFunc(ctx, l.close)
	stopSession := context.AfterFunc(s.ctx, l.close)
	s.mu.Lock()
	s.links = append(s.links, l)
	s.notifyLocked()
	s.mu.Unlock()
	defer func() {
		l.close()
		stop()
		stopSession()
		s.mu.Lock()
		for i, candidate := range s.links {
			if candidate == l {
				s.links = append(s.links[:i], s.links[i+1:]...)
				break
			}
		}
		s.notifyLocked()
		s.mu.Unlock()
	}()
	if heartbeat {
		go s.heartbeat(l)
	}
	for {
		if err := conn.SetReadDeadline(time.Now().Add(readTimeout)); err != nil {
			return err
		}
		frame, err := protocol.ReadFrame(conn)
		if err != nil {
			return err
		}
		if frame.SessionID != s.id {
			return errors.New("frame session ID mismatch")
		}
		switch frame.Type {
		case protocol.TypePing:
			frame.Type = protocol.TypePong
			if err := s.writeOn(l, frame); err != nil {
				return err
			}
		case protocol.TypePong:
			select {
			case l.pong <- binary.BigEndian.Uint64(frame.Payload):
			default:
			}
		case protocol.TypeOpenStream, protocol.TypeOpenStreamAck, protocol.TypeData, protocol.TypeAck,
			protocol.TypeWindowUpdate, protocol.TypeFin, protocol.TypeReset, protocol.TypeCloseStream:
			if frame.StreamID == 0 {
				return errors.New("stream frame has zero ID")
			}
			s.dispatch(frame)
		default:
			return fmt.Errorf("unexpected frame type 0x%02x", frame.Type)
		}
	}
}

func (l *link) close() {
	l.once.Do(func() {
		close(l.dead)
		_ = l.conn.SetDeadline(time.Now())
		_ = l.conn.Close()
	})
}

func (s *Session) heartbeat(l *link) {
	ticker := time.NewTicker(pingInterval)
	defer ticker.Stop()
	for id := uint64(1); ; id++ {
		payload := binary.BigEndian.AppendUint64(nil, id)
		started := time.Now()
		if err := s.writeOn(l, protocol.Frame{Type: protocol.TypePing, SessionID: s.id, Payload: payload}); err != nil {
			l.close()
			return
		}
		select {
		case answer := <-l.pong:
			if answer != id {
				l.close()
				return
			}
			s.mu.Lock()
			l.observeRTT(time.Since(started))
			s.mu.Unlock()
		case <-ticker.C:
			l.close()
			return
		case <-l.dead:
			return
		}
		select {
		case <-ticker.C:
		case <-l.dead:
			return
		}
	}
}

func (s *Session) writeOn(l *link, frame protocol.Frame) error {
	timeout := time.NewTimer(writeTimeout)
	defer timeout.Stop()
	select {
	case l.gate <- struct{}{}:
		return s.write(l, frame, time.Now().Add(writeTimeout))
	case <-l.dead:
		return net.ErrClosed
	case <-timeout.C:
		return context.DeadlineExceeded
	}
}

func (s *Session) write(l *link, frame protocol.Frame, deadline time.Time) error {
	defer s.releaseGate(l)
	if err := l.conn.SetWriteDeadline(deadline); err != nil {
		l.close()
		return err
	}
	if err := protocol.WriteFrame(l.conn, frame); err != nil {
		l.close()
		return err
	}
	return nil
}

func (s *Session) releaseGate(l *link) {
	<-l.gate
	s.mu.Lock()
	s.notifyLocked()
	s.mu.Unlock()
}

func (s *Session) send(ctx context.Context, frame protocol.Frame) error {
	return s.sendFrame(ctx, frame, nil, nil, true)
}

func (s *Session) sendFrame(ctx context.Context, frame protocol.Frame, avoid *link, assign func(*link) bool, wait bool) error {
	frame.SessionID = s.id
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if s.ctx.Err() != nil {
			return ErrClosed
		}
		s.mu.Lock()
		var selected *link
		if assign == nil {
			selected = s.selectControlLinkLocked()
		} else {
			selected = s.selectDataLinkLocked(len(frame.Payload), avoid)
			if selected == nil && avoid != nil {
				selected = s.selectDataLinkLocked(len(frame.Payload), nil)
			}
		}
		changed := s.changed
		s.mu.Unlock()
		if selected != nil {
			if assign != nil && !assign(selected) {
				s.releaseData(selected, len(frame.Payload), 0)
				s.releaseGate(selected)
				return nil
			}
			deadline := time.Now().Add(writeTimeout)
			if end, ok := ctx.Deadline(); ok && end.Before(deadline) {
				deadline = end
			}
			if err := s.write(selected, frame, deadline); err == nil {
				return nil
			}
			avoid = selected
			continue
		}
		if !wait {
			return errLinkBusy
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return ctx.Err()
		case <-s.ctx.Done():
			return ErrClosed
		}
	}
}

func (s *Session) reply(frame protocol.Frame) {
	// Used only for terminal replies to duplicate or invalid stream frames.
	ctx, cancel := context.WithTimeout(s.ctx, writeTimeout)
	defer cancel()
	_ = s.send(ctx, frame)
}

// Open requests a TCP connection on the far side of the session.
func (s *Session) Open(ctx context.Context, target string) (*Stream, error) {
	if len(target) == 0 || len(target) > maxDestination {
		return nil, &OpenError{Status: OpenBadAddress}
	}
	s.mu.Lock()
	if len(s.streams) >= maxStreams || s.nextID == ^uint32(0) {
		s.mu.Unlock()
		return nil, errors.New("stream capacity exhausted")
	}
	s.nextID++
	stream := newStream(s, s.nextID, false)
	s.streams[stream.id] = stream
	s.mu.Unlock()
	frame := protocol.Frame{Type: protocol.TypeOpenStream, StreamID: stream.id, Payload: []byte(target)}
	ticker := time.NewTicker(retransmitInterval)
	defer ticker.Stop()
	for {
		if err := s.send(ctx, frame); err != nil {
			stream.abort(err, true)
			return nil, err
		}
		select {
		case <-stream.opened:
			if status := stream.openStatus; status != OpenOK {
				err := &OpenError{Status: status}
				stream.abort(err, false)
				return nil, err
			}
			return stream, nil
		case <-stream.ctx.Done():
			return nil, stream.failure()
		case <-ctx.Done():
			stream.abort(ctx.Err(), true)
			return nil, ctx.Err()
		case <-ticker.C:
		}
	}
}

func (s *Session) dispatch(frame protocol.Frame) {
	s.mu.Lock()
	stream := s.streams[frame.StreamID]
	if stream != nil {
		s.mu.Unlock()
		stream.receive(frame)
		return
	}
	retired := s.retired[frame.StreamID%replayWindow]
	if frame.Type != protocol.TypeOpenStream {
		if frame.Type == protocol.TypeReset && len(frame.Payload) == 0 && frame.Sequence == 0 {
			if frame.Flags == 0 && retired.id < frame.StreamID {
				s.retired[frame.StreamID%replayWindow] = terminal{id: frame.StreamID, frame: frame}
			}
			if frame.Flags == ackReset && retired.id == frame.StreamID {
				s.retired[frame.StreamID%replayWindow].retryUntil = time.Time{}
			}
			s.mu.Unlock()
			if frame.Flags == 0 {
				s.queueReply(protocol.Frame{Type: protocol.TypeReset, StreamID: frame.StreamID, Flags: ackReset})
			}
			return
		}
		s.mu.Unlock()
		if retired.id == frame.StreamID && (frame.Type == protocol.TypeData || frame.Type == protocol.TypeFin) {
			s.queueReply(retired.frame)
		}
		return
	}
	if retired.id == frame.StreamID {
		s.mu.Unlock()
		s.queueReply(retired.frame)
		return
	}
	if s.open == nil || frame.Flags != 0 || frame.Sequence != 0 || len(frame.Payload) == 0 || len(frame.Payload) > maxDestination ||
		len(s.streams) >= maxStreams || (s.highest >= replayWindow && frame.StreamID <= s.highest-replayWindow) {
		reply := protocol.Frame{Type: protocol.TypeOpenStreamAck, StreamID: frame.StreamID, Payload: []byte{byte(OpenFailed)}}
		if retired.id < frame.StreamID {
			s.retired[frame.StreamID%replayWindow] = terminal{id: frame.StreamID, frame: reply}
		}
		s.mu.Unlock()
		s.queueReply(reply)
		return
	}
	s.highest = max(s.highest, frame.StreamID)
	stream = newStream(s, frame.StreamID, true)
	s.streams[stream.id] = stream
	s.mu.Unlock()
	go s.accept(stream, string(frame.Payload))
}

func (s *Session) queueReply(frame protocol.Frame) {
	select {
	case s.replies <- frame:
	default:
	}
}

func (s *Session) accept(stream *Stream, target string) {
	conn, err := s.open(stream.ctx, target)
	status := OpenOK
	if err != nil {
		status = OpenFailed
		var openErr *OpenError
		if errors.As(err, &openErr) {
			status = openErr.Status
		}
	}
	ack := protocol.Frame{Type: protocol.TypeOpenStreamAck, StreamID: stream.id, Payload: []byte{byte(status)}}
	if status != OpenOK {
		stream.finish(err, ack)
		s.queueReply(ack)
		return
	}
	stream.setOpen(status)
	if err := s.send(stream.ctx, ack); err != nil {
		_ = conn.Close()
		stream.abort(err, false)
		return
	}
	_ = Relay(stream, conn)
}

func (s *Session) retire(stream *Stream, frame protocol.Frame) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.streams[stream.id] == stream {
		delete(s.streams, stream.id)
		slot := &s.retired[stream.id%replayWindow]
		if slot.id < stream.id {
			*slot = terminal{id: stream.id, frame: frame}
		}
	}
}

func (s *Session) retryReset(frame protocol.Frame) {
	s.mu.Lock()
	slot := &s.retired[frame.StreamID%replayWindow]
	if slot.id == frame.StreamID {
		slot.retryUntil = time.Now().Add(RecoveryTimeout)
	}
	s.mu.Unlock()
	s.queueReply(frame)
}

func (s *Session) retransmitResets(now time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.links) == 0 {
		return
	}
	for i := range s.retired {
		item := &s.retired[i]
		if now.Before(item.retryUntil) {
			s.queueReply(item.frame)
		}
	}
}

// Relay forwards one stream to a TCP connection and preserves half-closes.
func Relay(stream *Stream, conn net.Conn) error {
	defer conn.Close()

	stop := context.AfterFunc(stream.ctx, func() { _ = conn.Close() })
	defer stop()
	results := make(chan error, 2)
	go func() {
		_, err := io.Copy(stream, conn)
		if err == nil {
			err = stream.CloseWrite()
		}
		results <- err
	}()
	go func() {
		_, err := io.Copy(conn, stream)
		if err == nil {
			if half, ok := conn.(interface{ CloseWrite() error }); ok {
				err = half.CloseWrite()
			} else {
				err = conn.Close()
			}
		}
		results <- err
	}()
	first := <-results
	if first != nil {
		stream.abort(first, true)
		_ = conn.Close()
	}
	second := <-results
	if second != nil {
		stream.abort(second, true)
	}
	return errors.Join(first, second)
}
