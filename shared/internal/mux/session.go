// Package mux carries independent TCP streams over the tunnels of a session.
package mux

import (
	"context"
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
	readTimeout        = 60 * time.Second
	writeTimeout       = 10 * time.Second
	pingInterval       = 10 * time.Second
	pongTimeout        = 25 * time.Second
	retransmitInterval = time.Second
	RecoveryTimeout    = 30 * time.Second
)

var (
	ErrClosed      = errors.New("session closed")
	ErrReset       = errors.New("stream reset")
	errLinkBusy    = errors.New("no link currently available for retransmission")
	errPongTimeout = errors.New("tunnel heartbeat timed out waiting for PONG")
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
	id          protocol.SessionID
	open        Opener
	diagnostics Opener
	ctx         context.Context
	cancel      context.CancelFunc

	mu         sync.Mutex
	changed    chan struct{}
	links      []*link
	nextLink   int
	foreground int
	linkID     uint64
	streams    map[uint32]*Stream
	nextID     uint32
	highest    uint32
	retired    [replayWindow]terminal
	replies    chan protocol.Frame
}

type link struct {
	conn net.Conn
	gate chan struct{}
	dead chan struct{}
	once sync.Once
	// Set by the first close and read after that close has completed.
	failure error
	pingMu  sync.Mutex
	pingID  uint64
	pings   map[uint64]chan time.Time
	// Scheduling fields are protected by Session.mu.
	weight                   int
	inFlight                 int
	rate                     float64
	rtt                      time.Duration
	id                       string
	connectedAt              time.Time
	sentBytes, receivedBytes uint64
}

func NewSession(parent context.Context, id protocol.SessionID, open Opener) *Session {
	return NewSessionWithDiagnostics(parent, id, open, nil)
}

func NewSessionWithDiagnostics(parent context.Context, id protocol.SessionID, open, diagnostics Opener) *Session {
	ctx, cancel := context.WithCancel(parent)
	s := &Session{id: id, open: open, diagnostics: diagnostics, ctx: ctx, cancel: cancel, changed: make(chan struct{}), streams: make(map[uint32]*Stream), replies: make(chan protocol.Frame, 256)}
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
	return s.RunNamedLink(ctx, conn, heartbeat, "")
}

func (s *Session) RunNamedLink(ctx context.Context, conn net.Conn, heartbeat bool, name string) (runErr error) {
	l := &link{conn: conn, gate: make(chan struct{}, 1), dead: make(chan struct{})}
	stop := context.AfterFunc(ctx, l.close)
	stopSession := context.AfterFunc(s.ctx, l.close)
	s.mu.Lock()
	s.linkID++
	if name == "" {
		name = fmt.Sprint(s.linkID)
	}
	l.id, l.connectedAt = name, time.Now().UTC()
	s.links = append(s.links, l)
	s.notifyLocked()
	s.mu.Unlock()
	defer func() {
		l.close()
		if l.failure != nil {
			runErr = l.failure
		}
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
		go func() {
			if err := s.heartbeat(l, pingInterval, pongTimeout); err != nil {
				l.fail(err)
			}
		}()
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
			l.receivedPong(frame.Payload)
		case protocol.TypeOpenStream, protocol.TypeOpenStreamAck, protocol.TypeData, protocol.TypeAck,
			protocol.TypeWindowUpdate, protocol.TypeFin, protocol.TypeReset, protocol.TypeCloseStream:
			if frame.StreamID == 0 {
				return errors.New("stream frame has zero ID")
			}
			if frame.Type == protocol.TypeData {
				s.mu.Lock()
				l.receivedBytes += uint64(len(frame.Payload))
				s.mu.Unlock()
			}
			s.dispatch(frame)
		default:
			return fmt.Errorf("unexpected frame type 0x%02x", frame.Type)
		}
	}
}

func (l *link) close() {
	l.fail(nil)
}

func (l *link) fail(cause error) {
	l.once.Do(func() {
		l.failure = cause
		close(l.dead)
		_ = l.conn.SetDeadline(time.Now())
		_ = l.conn.Close()
	})
}

func (s *Session) heartbeat(l *link, interval, responseTimeout time.Duration) error {
	for {
		elapsed, err := s.ping(s.ctx, l, responseTimeout)
		if err != nil {
			return err
		}
		s.mu.Lock()
		l.observeRTT(elapsed)
		s.mu.Unlock()
		next := time.NewTimer(interval)
		select {
		case <-next.C:
		case <-l.dead:
			next.Stop()
			return nil
		}
	}
}

func (s *Session) writeOn(l *link, frame protocol.Frame) error {
	_, err := s.timedWriteOn(s.ctx, l, frame)
	return err
}

func (s *Session) timedWriteOn(ctx context.Context, l *link, frame protocol.Frame) (time.Time, error) {
	timeout := time.NewTimer(writeTimeout)
	defer timeout.Stop()
	select {
	case l.gate <- struct{}{}:
		started := time.Now()
		return started, s.write(l, frame, started.Add(writeTimeout))
	case <-ctx.Done():
		return time.Time{}, ctx.Err()
	case <-l.dead:
		return time.Time{}, net.ErrClosed
	case <-timeout.C:
		return time.Time{}, context.DeadlineExceeded
	}
}

func (s *Session) write(l *link, frame protocol.Frame, deadline time.Time) error {
	defer s.releaseGate(l)
	if err := l.conn.SetWriteDeadline(deadline); err != nil {
		l.fail(fmt.Errorf("set tunnel write deadline: %w", err))
		return err
	}
	if err := protocol.WriteFrame(l.conn, frame); err != nil {
		l.fail(err)
		return err
	}
	if frame.Type == protocol.TypeData {
		s.mu.Lock()
		l.sentBytes += uint64(len(frame.Payload))
		s.mu.Unlock()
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
	return s.sendFrame(ctx, frame, sendOptions{wait: true})
}

type sendOptions struct {
	avoid      *link
	assign     func(*link) bool
	wait       bool
	background bool
}

func (s *Session) sendFrame(ctx context.Context, frame protocol.Frame, options sendOptions) error {
	frame.SessionID = s.id
	if options.assign != nil && !options.background {
		s.mu.Lock()
		s.foreground++
		s.mu.Unlock()
		defer func() {
			s.mu.Lock()
			s.foreground--
			s.notifyLocked()
			s.mu.Unlock()
		}()
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if s.ctx.Err() != nil {
			return ErrClosed
		}
		s.mu.Lock()
		var selected *link
		if options.assign == nil {
			selected = s.selectControlLinkLocked()
		} else if !options.background || s.foreground == 0 {
			selected = s.selectDataLinkLocked(len(frame.Payload), options.avoid)
			if selected == nil && options.avoid != nil {
				selected = s.selectDataLinkLocked(len(frame.Payload), nil)
			}
		}
		changed := s.changed
		s.mu.Unlock()
		if selected != nil {
			if options.assign != nil && !options.assign(selected) {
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
			options.avoid = selected
			continue
		}
		if !options.wait {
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
	return s.openStream(ctx, 0, target)
}

const diagnosticsFlag = 1
const diagnosticSpeedFlag = diagnosticsFlag | 2
const diagnosticsTarget = "diagnostics"

// OpenDiagnostics opens the authenticated in-session endpoint at the peer.
func (s *Session) OpenDiagnostics(ctx context.Context) (*Stream, error) {
	return s.openStream(ctx, diagnosticsFlag, diagnosticsTarget)
}

func (s *Session) OpenSpeedTest(ctx context.Context) (*Stream, error) {
	return s.openStream(ctx, diagnosticSpeedFlag, diagnosticsTarget)
}

type diagnosticSpeedKey struct{}

func IsSpeedTest(ctx context.Context) bool {
	value, _ := ctx.Value(diagnosticSpeedKey{}).(bool)
	return value
}

func (s *Session) openStream(ctx context.Context, flags uint16, target string) (*Stream, error) {
	s.mu.Lock()
	if len(s.streams) >= maxStreams || s.nextID == ^uint32(0) {
		s.mu.Unlock()
		return nil, errors.New("stream capacity exhausted")
	}
	s.nextID++
	stream := newStream(s, s.nextID, false, flags == diagnosticSpeedFlag)
	s.streams[stream.id] = stream
	s.mu.Unlock()
	frame := protocol.Frame{Type: protocol.TypeOpenStream, Flags: flags, StreamID: stream.id, Payload: []byte(target)}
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
	var opener Opener
	switch frame.Flags {
	case 0:
		opener = s.open
	case diagnosticsFlag, diagnosticSpeedFlag:
		if string(frame.Payload) == diagnosticsTarget {
			opener = s.diagnostics
		}
	}
	if opener == nil || frame.Sequence != 0 || len(frame.Payload) == 0 || len(frame.Payload) > maxDestination ||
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
	stream = newStream(s, frame.StreamID, true, frame.Flags == diagnosticSpeedFlag)
	s.streams[stream.id] = stream
	s.mu.Unlock()
	go s.accept(stream, opener, string(frame.Payload))
}

func (s *Session) queueReply(frame protocol.Frame) {
	select {
	case s.replies <- frame:
	default:
	}
}

func (s *Session) accept(stream *Stream, opener Opener, target string) {
	ctx := stream.ctx
	if stream.background {
		ctx = context.WithValue(ctx, diagnosticSpeedKey{}, true)
	}
	conn, err := opener(ctx, target)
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
