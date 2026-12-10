// Package protocol defines the MultiTunnel v1 wire format.
package protocol

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
)

const (
	Magic             = "MTUN"
	Version           = 1
	HeaderSize        = 40
	MaxPayloadSize    = 64 * 1024
	DefaultDataSize   = 16 * 1024
	MaxHelloTokenSize = 4096
	PingPayloadSize   = 8
)

type FrameType uint8

const (
	TypeHello         FrameType = 0x01
	TypeHelloAck      FrameType = 0x02
	TypeData          FrameType = 0x03
	TypeAck           FrameType = 0x04
	TypeOpenStream    FrameType = 0x05
	TypeOpenStreamAck FrameType = 0x06
	TypeCloseStream   FrameType = 0x07
	TypePing          FrameType = 0x08
	TypePong          FrameType = 0x09
	TypeFin           FrameType = 0x0A
	TypeReset         FrameType = 0x0B
	TypeWindowUpdate  FrameType = 0x0C
)

type HelloStatus uint8

const (
	HelloSuccess     HelloStatus = 0x00
	HelloAuthFailed  HelloStatus = 0x01
	HelloUnavailable HelloStatus = 0x02
)

type SessionID [16]byte

type Frame struct {
	Type      FrameType
	Flags     uint16
	SessionID SessionID
	StreamID  uint32
	Sequence  uint64
	Payload   []byte
}

var (
	ErrMagic          = errors.New("invalid frame magic")
	ErrVersion        = errors.New("unsupported frame version")
	ErrFrameType      = errors.New("unknown frame type")
	ErrPayloadTooLong = errors.New("frame payload exceeds limit")
	ErrControlFrame   = errors.New("invalid registration or heartbeat frame")
)

// ReadFrame reads one complete frame. It returns io.EOF at a frame boundary;
// a truncated header or payload returns an error matching io.ErrUnexpectedEOF.
func ReadFrame(r io.Reader) (Frame, error) {
	var header [HeaderSize]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return Frame{}, err
	}
	if string(header[:4]) != Magic {
		return Frame{}, ErrMagic
	}
	if header[4] != Version {
		return Frame{}, fmt.Errorf("%w: %d", ErrVersion, header[4])
	}
	frame := Frame{
		Type:     FrameType(header[5]),
		Flags:    binary.BigEndian.Uint16(header[6:8]),
		StreamID: binary.BigEndian.Uint32(header[24:28]),
		Sequence: binary.BigEndian.Uint64(header[28:36]),
	}
	copy(frame.SessionID[:], header[8:24])
	length := binary.BigEndian.Uint32(header[36:40])
	if err := frame.validateHeader(length); err != nil {
		return Frame{}, err
	}
	if length != 0 {
		frame.Payload = make([]byte, int(length))
		if _, err := io.ReadFull(r, frame.Payload); err != nil {
			if err == io.EOF {
				err = io.ErrUnexpectedEOF
			}
			return Frame{}, fmt.Errorf("read frame payload: %w", err)
		}
	}
	if err := frame.validatePayload(); err != nil {
		return Frame{}, err
	}
	return frame, nil
}

// WriteFrame validates and writes a frame. Callers must serialize writes to a
// shared stream and discard the stream after an incomplete write.
func WriteFrame(w io.Writer, frame Frame) error {
	if len(frame.Payload) > MaxPayloadSize {
		return ErrPayloadTooLong
	}
	length := uint32(len(frame.Payload))
	if err := frame.validateHeader(length); err != nil {
		return err
	}
	if err := frame.validatePayload(); err != nil {
		return err
	}
	var header [HeaderSize]byte
	copy(header[:4], Magic)
	header[4] = Version
	header[5] = byte(frame.Type)
	binary.BigEndian.PutUint16(header[6:8], frame.Flags)
	copy(header[8:24], frame.SessionID[:])
	binary.BigEndian.PutUint32(header[24:28], frame.StreamID)
	binary.BigEndian.PutUint64(header[28:36], frame.Sequence)
	binary.BigEndian.PutUint32(header[36:40], length)
	if err := writeAll(w, header[:]); err != nil {
		return fmt.Errorf("write frame header: %w", err)
	}
	if err := writeAll(w, frame.Payload); err != nil {
		return fmt.Errorf("write frame payload: %w", err)
	}
	return nil
}

func writeAll(w io.Writer, data []byte) error {
	for len(data) > 0 {
		n, err := w.Write(data)
		if err != nil {
			return err
		}
		if n <= 0 || n > len(data) {
			return io.ErrShortWrite
		}
		data = data[n:]
	}
	return nil
}

func (frame Frame) validateHeader(length uint32) error {
	if frame.Type < TypeHello || frame.Type > TypeWindowUpdate {
		return fmt.Errorf("%w: 0x%02x", ErrFrameType, frame.Type)
	}
	if length > MaxPayloadSize {
		return ErrPayloadTooLong
	}
	switch frame.Type {
	case TypeHello, TypeHelloAck, TypePing, TypePong:
		if frame.Flags != 0 || frame.StreamID != 0 || frame.Sequence != 0 {
			return fmt.Errorf("%w: flags, stream ID and sequence must be zero", ErrControlFrame)
		}
	}
	switch frame.Type {
	case TypeHello:
		if length == 0 || length > MaxHelloTokenSize {
			return fmt.Errorf("%w: invalid HELLO token length", ErrControlFrame)
		}
	case TypeHelloAck:
		if length != 1 {
			return fmt.Errorf("%w: HELLO_ACK must contain one status byte", ErrControlFrame)
		}
	case TypePing, TypePong:
		if length != PingPayloadSize || frame.SessionID == (SessionID{}) {
			return fmt.Errorf("%w: PING and PONG require a session ID and an 8-byte payload", ErrControlFrame)
		}
	}
	return nil
}

func (frame Frame) validatePayload() error {
	if frame.Type == TypeHelloAck {
		status := HelloStatus(frame.Payload[0])
		hasSession := frame.SessionID != (SessionID{})
		if status > HelloUnavailable || (status == HelloSuccess) != hasSession {
			return fmt.Errorf("%w: invalid HELLO_ACK status or session ID", ErrControlFrame)
		}
	}
	return nil
}
