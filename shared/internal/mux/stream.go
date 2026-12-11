package mux

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"sort"
	"sync"
	"time"

	"org.agty.multitunnel/internal/protocol"
)

const (
	streamWindow = 256 * 1024
	streamFrames = 128
	ackFin       = 1
	ackReset     = 1
)

type ackKey struct {
	sequence uint64
	flags    uint16
}

type outbound struct {
	payload  []byte
	sentAt   time.Time
	link     *link
	attempts int
	sending  bool
}

type Stream struct {
	session *Session
	id      uint32
	ctx     context.Context
	cancel  context.CancelFunc
	opened  chan struct{}
	work    chan struct{}

	readMu  sync.Mutex
	writeMu sync.Mutex
	mu      sync.Mutex
	changed chan struct{}
	err     error
	ended   bool

	openReady  bool
	openStatus OpenStatus
	inbound    bool
	background bool

	sentSeq       uint64
	sentBytes     uint64
	creditedSeq   uint64
	creditedBytes uint64
	pending       map[uint64]outbound
	sentFin       bool
	finAcked      bool

	received    map[uint64][]byte
	readSeq     uint64
	readBytes   uint64
	readOffset  int
	queuedBytes int
	gotFin      bool
	finSeq      uint64
	readEOF     bool
	acks        map[ackKey]struct{}
	windowDirty bool
}

func newStream(session *Session, id uint32, inbound, background bool) *Stream {
	ctx, cancel := context.WithCancel(session.ctx)
	stream := &Stream{
		session: session, id: id, ctx: ctx, cancel: cancel, opened: make(chan struct{}), work: make(chan struct{}, 1), changed: make(chan struct{}),
		pending: make(map[uint64]outbound), received: make(map[uint64][]byte), acks: make(map[ackKey]struct{}), inbound: inbound, background: background,
	}
	go stream.controls()
	go stream.retransmit()
	return stream
}

func (s *Stream) notifyLocked() {
	close(s.changed)
	s.changed = make(chan struct{})
}

func (s *Stream) scheduleLocked() {
	select {
	case s.work <- struct{}{}:
	default:
	}
}

func (s *Stream) failure() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.failureLocked()
}

func (s *Stream) failureLocked() error {
	if s.err != nil {
		return s.err
	}
	return net.ErrClosed
}

func (s *Stream) setOpen(status OpenStatus) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ended || s.openReady {
		return
	}
	s.openReady, s.openStatus = true, status
	close(s.opened)
}

func (s *Stream) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	s.readMu.Lock()
	defer s.readMu.Unlock()
	for {
		s.mu.Lock()
		if s.readEOF {
			s.mu.Unlock()
			return 0, io.EOF
		}
		if s.ended || s.ctx.Err() != nil {
			err := s.failureLocked()
			s.mu.Unlock()
			return 0, err
		}
		seq := s.readSeq + 1
		if next, ok := s.received[seq]; ok {
			n := copy(p, next[s.readOffset:])
			s.readOffset += n
			if s.readOffset == len(next) {
				delete(s.received, seq)
				s.readSeq = seq
				s.readOffset = 0
				s.readBytes += uint64(len(next))
				s.queuedBytes -= len(next)
				s.windowDirty = true
				s.scheduleLocked()
			}
			s.mu.Unlock()
			return n, nil
		}
		if s.gotFin && s.readSeq == s.finSeq {
			s.readEOF = true
			done := s.completeLocked()
			s.mu.Unlock()
			if done {
				s.complete()
			}
			return 0, io.EOF
		}
		changed := s.changed
		s.mu.Unlock()
		select {
		case <-changed:
		case <-s.ctx.Done():
			return 0, s.failure()
		}
	}
}

func (s *Stream) Write(p []byte) (int, error) {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	var written int
	for len(p) > 0 {
		s.mu.Lock()
		if s.ended || s.sentFin || s.ctx.Err() != nil {
			err := s.failureLocked()
			s.mu.Unlock()
			return written, err
		}
		available := streamWindow - (s.sentBytes - s.creditedBytes)
		if available == 0 || s.sentSeq-s.creditedSeq >= streamFrames || len(s.pending) >= streamFrames {
			changed := s.changed
			s.mu.Unlock()
			select {
			case <-changed:
				continue
			case <-s.ctx.Done():
				return written, s.failure()
			}
		}
		// Fold an already available tail of up to 4 KiB into this DATA frame.
		// Never wait for another Write or EOF to fill it.
		n := min(len(p), int(available))
		if n > protocol.DefaultDataSize+4*1024 {
			n = protocol.DefaultDataSize
		}
		s.sentSeq++
		s.sentBytes += uint64(n)
		seq := s.sentSeq
		payload := append([]byte(nil), p[:n]...)
		s.pending[seq] = outbound{payload: payload}
		s.mu.Unlock()
		if err := s.transmit(seq, true); err != nil {
			return written, err
		}
		written += n
		p = p[n:]
	}
	return written, nil
}

func (s *Stream) CloseWrite() error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	s.mu.Lock()
	if s.sentFin {
		s.mu.Unlock()
		return nil
	}
	if s.ended || s.ctx.Err() != nil {
		err := s.failureLocked()
		s.mu.Unlock()
		return err
	}
	s.sentFin = true
	seq := s.sentSeq
	s.mu.Unlock()
	return s.session.send(s.ctx, protocol.Frame{Type: protocol.TypeFin, StreamID: s.id, Sequence: seq})
}

func (s *Stream) Close() error {
	s.abort(net.ErrClosed, true)
	return nil
}

func (s *Stream) abort(err error, notify bool) {
	frame := protocol.Frame{Type: protocol.TypeReset, StreamID: s.id}
	if s.finish(err, frame) && notify {
		s.session.retryReset(frame)
	}
}

func (s *Stream) finish(err error, frame protocol.Frame) bool {
	s.mu.Lock()
	if s.ended {
		s.mu.Unlock()
		return false
	}
	s.ended, s.err = true, err
	for seq := range s.pending {
		s.releasePendingLocked(seq, false)
	}
	s.mu.Unlock()
	s.session.retire(s, frame)
	s.cancel()
	return true
}

func (s *Stream) completeLocked() bool {
	return s.readEOF && s.sentFin && s.finAcked && len(s.pending) == 0
}

func (s *Stream) complete() {
	frame := protocol.Frame{Type: protocol.TypeCloseStream, StreamID: s.id}
	if s.finish(nil, frame) {
		s.session.queueReply(frame)
	}
}

func (s *Stream) receive(frame protocol.Frame) {
	if frame.Type == protocol.TypeReset {
		if frame.Flags == 0 && frame.Sequence == 0 && len(frame.Payload) == 0 {
			s.abort(ErrReset, false)
			s.session.queueReply(protocol.Frame{Type: protocol.TypeReset, StreamID: s.id, Flags: ackReset})
		}
		return
	}
	if frame.Type == protocol.TypeOpenStreamAck {
		if !s.inbound && frame.Flags == 0 && frame.Sequence == 0 && len(frame.Payload) == 1 {
			s.setOpen(OpenStatus(frame.Payload[0]))
		} else {
			s.abort(ErrReset, true)
		}
		return
	}
	s.mu.Lock()
	if s.ended {
		s.mu.Unlock()
		return
	}
	valid := true
	switch frame.Type {
	case protocol.TypeOpenStream:
		if s.inbound && s.openReady {
			s.session.queueReply(protocol.Frame{Type: protocol.TypeOpenStreamAck, StreamID: s.id, Payload: []byte{byte(s.openStatus)}})
		}
	case protocol.TypeData:
		valid = s.receiveDataLocked(frame)
	case protocol.TypeAck:
		valid = s.receiveAckLocked(frame)
	case protocol.TypeWindowUpdate:
		valid = s.receiveWindowLocked(frame)
	case protocol.TypeFin:
		valid = s.receiveFinLocked(frame)
	case protocol.TypeCloseStream:
		valid = frame.Flags == 0 && frame.Sequence == 0 && len(frame.Payload) == 0 && s.sentFin && s.gotFin
		if valid {
			for seq := range s.pending {
				s.releasePendingLocked(seq, false)
			}
			s.finAcked = true
		}
	}
	s.notifyLocked()
	done := s.completeLocked()
	s.mu.Unlock()
	if !valid {
		s.abort(ErrReset, true)
	} else if done {
		s.complete()
	}
}

func (s *Stream) receiveDataLocked(frame protocol.Frame) bool {
	seq := frame.Sequence
	if frame.Flags != 0 || seq == 0 || len(frame.Payload) == 0 || seq > s.readSeq+streamFrames || (s.gotFin && seq > s.finSeq) {
		return false
	}
	if _, exists := s.received[seq]; !exists && seq > s.readSeq {
		if s.queuedBytes+len(frame.Payload) > streamWindow {
			return false
		}
		s.received[seq] = frame.Payload
		s.queuedBytes += len(frame.Payload)
	}
	s.ackLocked(ackKey{sequence: seq})
	return true
}

func (s *Stream) receiveAckLocked(frame protocol.Frame) bool {
	if len(frame.Payload) != 0 || frame.Sequence > s.sentSeq {
		return false
	}
	switch frame.Flags {
	case 0:
		if frame.Sequence == 0 {
			return false
		}
		s.releasePendingLocked(frame.Sequence, true)
	case ackFin:
		if !s.sentFin || frame.Sequence != s.sentSeq {
			return false
		}
		s.finAcked = true
	default:
		return false
	}
	return true
}

func (s *Stream) receiveWindowLocked(frame protocol.Frame) bool {
	if frame.Flags != 0 || len(frame.Payload) != 8 || frame.Sequence > s.sentSeq {
		return false
	}
	count := binary.BigEndian.Uint64(frame.Payload)
	if count > s.sentBytes {
		return false
	}
	if frame.Sequence > s.creditedSeq {
		if count <= s.creditedBytes {
			return false
		}
		s.creditedSeq, s.creditedBytes = frame.Sequence, count
		for seq := range s.pending {
			if seq <= frame.Sequence {
				s.releasePendingLocked(seq, false)
			}
		}
	}
	return true
}

func (s *Stream) releasePendingLocked(seq uint64, measured bool) {
	frame, exists := s.pending[seq]
	if !exists {
		return
	}
	delete(s.pending, seq)
	var elapsed time.Duration
	if measured && frame.attempts == 1 {
		elapsed = time.Since(frame.sentAt)
	}
	s.session.releaseData(frame.link, len(frame.payload), elapsed)
}

func (s *Stream) transmit(seq uint64, wait bool) error {
	s.mu.Lock()
	frame, pending := s.pending[seq]
	if !pending || frame.sending {
		s.mu.Unlock()
		return nil
	}
	previous := frame.link
	s.session.releaseData(previous, len(frame.payload), 0)
	frame.link, frame.sending = nil, true
	s.pending[seq] = frame
	s.mu.Unlock()
	assign := func(selected *link) bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		data, pending := s.pending[seq]
		if !pending {
			return false
		}
		s.session.releaseData(data.link, len(data.payload), 0)
		data.link, data.sentAt = selected, time.Now()
		data.attempts++
		s.pending[seq] = data
		return true
	}
	err := s.session.sendFrame(s.ctx, protocol.Frame{Type: protocol.TypeData, StreamID: s.id, Sequence: seq, Payload: frame.payload},
		sendOptions{avoid: previous, assign: assign, wait: wait, background: s.background})
	s.mu.Lock()
	if data, pending := s.pending[seq]; pending {
		data.sending = false
		if errors.Is(err, errLinkBusy) {
			data.sentAt = time.Now().Add(-retransmitInterval)
		}
		s.pending[seq] = data
	}
	s.mu.Unlock()
	return err
}

func (s *Stream) receiveFinLocked(frame protocol.Frame) bool {
	seq := frame.Sequence
	if frame.Flags != 0 || len(frame.Payload) != 0 || seq < s.readSeq || seq > s.readSeq+streamFrames || (s.gotFin && s.finSeq != seq) {
		return false
	}
	for received := range s.received {
		if received > seq {
			return false
		}
	}
	s.gotFin, s.finSeq = true, seq
	s.ackLocked(ackKey{sequence: seq, flags: ackFin})
	return true
}

func (s *Stream) ackLocked(ack ackKey) {
	if len(s.acks) < 2*streamFrames || ack.flags == ackFin {
		s.acks[ack] = struct{}{}
		s.scheduleLocked()
	}
}

func (s *Stream) controls() {
	for {
		select {
		case <-s.ctx.Done():
			return
		case <-s.work:
		}
		s.mu.Lock()
		windowDirty := s.windowDirty
		seq, released := s.readSeq, s.readBytes
		acks := s.acks
		s.acks = make(map[ackKey]struct{})
		s.windowDirty = false
		s.mu.Unlock()
		for ack := range acks {
			frame := protocol.Frame{Type: protocol.TypeAck, StreamID: s.id, Sequence: ack.sequence, Flags: ack.flags}
			if err := s.session.send(s.ctx, frame); err != nil {
				return
			}
		}
		if windowDirty {
			frame := protocol.Frame{Type: protocol.TypeWindowUpdate, StreamID: s.id, Sequence: seq, Payload: binary.BigEndian.AppendUint64(nil, released)}
			if err := s.session.send(s.ctx, frame); err != nil {
				return
			}
		}
	}
}

func (s *Stream) retransmit() {
	ticker := time.NewTicker(retransmitInterval)
	defer ticker.Stop()
	for {
		select {
		case <-s.ctx.Done():
			return
		case <-ticker.C:
			s.mu.Lock()
			if s.shouldRepeatWindowLocked() {
				s.windowDirty = true
				s.scheduleLocked()
			}
			s.mu.Unlock()
			if !s.resend() {
				return
			}
		}
	}
}

// A sender below both initial limits can always send more DATA, even if every
// WINDOW_UPDATE was lost. Each subsequent read still sends fresh credit.
// FIN means the peer has already sent all its DATA in this direction.
func (s *Stream) shouldRepeatWindowLocked() bool {
	receivedBytes := s.readBytes + uint64(s.queuedBytes)
	receivedFrames := s.readSeq + uint64(len(s.received))
	return !s.gotFin && s.readSeq != 0 && (receivedBytes >= streamWindow || receivedFrames >= streamFrames)
}

func (s *Stream) resend() bool {
	s.mu.Lock()
	now := time.Now()
	var due []uint64
	for seq, frame := range s.pending {
		if !frame.sending && !frame.sentAt.IsZero() && now.Sub(frame.sentAt) >= s.session.retransmissionDelay(frame.link) {
			due = append(due, seq)
		}
	}
	fin := s.sentFin && !s.finAcked
	finSeq := s.sentSeq
	s.mu.Unlock()
	sort.Slice(due, func(i, j int) bool { return due[i] < due[j] })
	for _, seq := range due {
		if err := s.transmit(seq, false); err != nil && !errors.Is(err, errLinkBusy) {
			return false
		}
	}
	if fin {
		err := s.session.sendFrame(s.ctx, protocol.Frame{Type: protocol.TypeFin, StreamID: s.id, Sequence: finSeq}, sendOptions{})
		return err == nil || errors.Is(err, errLinkBusy)
	}
	return true
}
