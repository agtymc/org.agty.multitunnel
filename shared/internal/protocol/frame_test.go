package protocol

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"io"
	"reflect"
	"testing"
	"testing/iotest"
)

const dataFrameHex = "4d54554e01031234000102030405060708090a0b0c0d0e0f0102030405060708090a0b0c00000003aabbcc"

func TestFrameWireFormat(t *testing.T) {
	wire := fixture(t)
	want := Frame{
		Type:      TypeData,
		Flags:     0x1234,
		SessionID: SessionID{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15},
		StreamID:  0x01020304,
		Sequence:  0x05060708090a0b0c,
		Payload:   []byte{0xaa, 0xbb, 0xcc},
	}
	source := iotest.OneByteReader(io.MultiReader(bytes.NewReader(wire), bytes.NewReader(wire)))
	for i := 0; i < 2; i++ {
		got, err := ReadFrame(source)
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("frame %d: ReadFrame() = %#v, %v; want %#v", i, got, err, want)
		}
	}
	if _, err := ReadFrame(source); err != io.EOF {
		t.Fatalf("ReadFrame at frame boundary: got %v, want EOF", err)
	}
	var output chunkWriter
	if err := WriteFrame(&output, want); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(output.Bytes(), wire) {
		t.Fatalf("encoded %x; want %x", output.Bytes(), wire)
	}
}

func TestReadFrameRejectsTruncation(t *testing.T) {
	wire := fixture(t)
	for offset := 1; offset < len(wire); offset++ {
		_, err := ReadFrame(bytes.NewReader(wire[:offset]))
		if !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("truncated at byte %d: got %v, want unexpected EOF", offset, err)
		}
	}
}

func TestReadFrameRejectsHeaderBeforePayload(t *testing.T) {
	cases := []struct {
		name   string
		mutate func([]byte)
		want   error
	}{
		{"magic", func(header []byte) { header[0] = 0 }, ErrMagic},
		{"version", func(header []byte) { header[4] = 2 }, ErrVersion},
		{"type zero", func(header []byte) { header[5] = 0 }, ErrFrameType},
		{"unknown type", func(header []byte) { header[5] = 0xff }, ErrFrameType},
		{"oversized", func(header []byte) { binary.BigEndian.PutUint32(header[36:], MaxPayloadSize+1) }, ErrPayloadTooLong},
		{"length overflows int32", func(header []byte) { binary.BigEndian.PutUint32(header[36:], 0xffffffff) }, ErrPayloadTooLong},
		{"oversized HELLO", func(header []byte) {
			copy(header[5:], make([]byte, HeaderSize-5))
			header[5] = byte(TypeHello)
			binary.BigEndian.PutUint32(header[36:], MaxHelloTokenSize+1)
		}, ErrControlFrame},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			header := fixture(t)[:HeaderSize]
			tc.mutate(header)
			source := io.MultiReader(bytes.NewReader(header), forbiddenReader{t})
			if _, err := ReadFrame(source); !errors.Is(err, tc.want) {
				t.Fatalf("ReadFrame() = %v; want %v", err, tc.want)
			}
		})
	}
}

func TestPayloadLimits(t *testing.T) {
	frame := Frame{Type: TypeData, Payload: make([]byte, MaxPayloadSize)}
	var output bytes.Buffer
	if err := WriteFrame(&output, frame); err != nil {
		t.Fatal(err)
	}
	decoded, err := ReadFrame(&output)
	if err != nil || len(decoded.Payload) != MaxPayloadSize || output.Len() != 0 {
		t.Fatalf("max-sized frame: payload length %d, remaining %d, error %v", len(decoded.Payload), output.Len(), err)
	}
	frame.Payload = append(frame.Payload, 0)
	if err := WriteFrame(&output, frame); !errors.Is(err, ErrPayloadTooLong) || output.Len() != 0 {
		t.Fatalf("oversized frame: wrote %d bytes, error %v", output.Len(), err)
	}
}

func TestWriteFrameReportsIncompleteWrites(t *testing.T) {
	frame := Frame{Type: TypeData, Payload: []byte{42}}
	if err := WriteFrame(stalledWriter{}, frame); !errors.Is(err, io.ErrShortWrite) {
		t.Fatalf("write without progress: got %v, want short write", err)
	}
	output := &limitedWriter{remaining: HeaderSize}
	if err := WriteFrame(output, frame); !errors.Is(err, io.ErrClosedPipe) || output.remaining != 0 {
		t.Fatalf("write interrupted after header: remaining %d, error %v", output.remaining, err)
	}
}

func TestRegistrationAndHeartbeatFrames(t *testing.T) {
	session := SessionID{1}
	request := []byte{0, 1, 2, 3, 4, 5, 6, 7}
	cases := []Frame{
		{Type: TypeHello, Payload: []byte("test token")},
		{Type: TypeHello, SessionID: session, Payload: make([]byte, MaxHelloTokenSize)},
		{Type: TypeHelloAck, SessionID: session, Payload: []byte{byte(HelloSuccess)}},
		{Type: TypeHelloAck, Payload: []byte{byte(HelloAuthFailed)}},
		{Type: TypeHelloAck, Payload: []byte{byte(HelloUnavailable)}},
		{Type: TypePing, SessionID: session, Payload: request},
		{Type: TypePong, SessionID: session, Payload: request},
	}
	for _, frame := range cases {
		var wire bytes.Buffer
		if err := WriteFrame(&wire, frame); err != nil {
			t.Fatalf("type 0x%02x: %v", frame.Type, err)
		}
		got, err := ReadFrame(&wire)
		if err != nil || !reflect.DeepEqual(got, frame) || wire.Len() != 0 {
			t.Fatalf("type 0x%02x: error %v, equal %t, bytes remaining %d", frame.Type, err, reflect.DeepEqual(got, frame), wire.Len())
		}
	}
}

func TestRejectsMalformedControlFrames(t *testing.T) {
	session := SessionID{1}
	request := make([]byte, PingPayloadSize)
	cases := map[string]Frame{
		"empty token":        {Type: TypeHello},
		"oversized token":    {Type: TypeHello, Payload: make([]byte, MaxHelloTokenSize+1)},
		"nonzero flags":      {Type: TypeHello, Flags: 1, Payload: []byte{1}},
		"nonzero stream ID":  {Type: TypePing, SessionID: session, StreamID: 1, Payload: request},
		"nonzero sequence":   {Type: TypePong, SessionID: session, Sequence: 1, Payload: request},
		"ack without status": {Type: TypeHelloAck, SessionID: session},
		"unknown status":     {Type: TypeHelloAck, Payload: []byte{3}},
		"success without ID": {Type: TypeHelloAck, Payload: []byte{byte(HelloSuccess)}},
		"refusal with ID":    {Type: TypeHelloAck, SessionID: session, Payload: []byte{byte(HelloAuthFailed)}},
		"ping without ID":    {Type: TypePing, Payload: request},
		"short pong":         {Type: TypePong, SessionID: session, Payload: request[:7]},
	}
	for name, frame := range cases {
		t.Run(name, func(t *testing.T) {
			var wire bytes.Buffer
			if err := WriteFrame(&wire, frame); !errors.Is(err, ErrControlFrame) || wire.Len() != 0 {
				t.Fatalf("invalid encoding: wrote %d bytes, error %v", wire.Len(), err)
			}
			// Write the frame as DATA to bypass control validation, then set the type on the wire.
			typ := frame.Type
			frame.Type = TypeData
			if err := WriteFrame(&wire, frame); err != nil {
				t.Fatal(err)
			}
			wire.Bytes()[5] = byte(typ)
			if _, err := ReadFrame(&wire); !errors.Is(err, ErrControlFrame) {
				t.Fatalf("invalid decoding: got %v, want ErrControlFrame", err)
			}
		})
	}
}

func FuzzReadFrame(f *testing.F) {
	wire := fixture(f)
	f.Add([]byte(nil))
	f.Add(wire[:HeaderSize-1])
	f.Add(wire)
	var hello bytes.Buffer
	if err := WriteFrame(&hello, Frame{Type: TypeHello, Payload: []byte("test token")}); err != nil {
		f.Fatal(err)
	}
	f.Add(hello.Bytes())
	f.Fuzz(func(t *testing.T, data []byte) {
		source := bytes.NewReader(data)
		frame, err := ReadFrame(source)
		if err != nil {
			return
		}
		var encoded bytes.Buffer
		if err := WriteFrame(&encoded, frame); err != nil {
			t.Fatalf("writing a decoded frame: %v", err)
		}
		if !bytes.Equal(encoded.Bytes(), data[:len(data)-source.Len()]) {
			t.Fatal("encoded frame differs from the consumed input")
		}
	})
}

func fixture(t testing.TB) []byte {
	t.Helper()
	data, err := hex.DecodeString(dataFrameHex)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

type forbiddenReader struct{ t *testing.T }

func (r forbiddenReader) Read([]byte) (int, error) {
	r.t.Fatal("attempted to read a payload after rejecting the header")
	return 0, io.EOF
}

type chunkWriter struct{ bytes.Buffer }

func (w *chunkWriter) Write(p []byte) (int, error) {
	return w.Buffer.Write(p[:min(len(p), 3)])
}

type stalledWriter struct{}

func (stalledWriter) Write([]byte) (int, error) { return 0, nil }

type limitedWriter struct{ remaining int }

func (w *limitedWriter) Write(p []byte) (int, error) {
	if w.remaining == 0 {
		return 0, io.ErrClosedPipe
	}
	n := min(w.remaining, len(p))
	w.remaining -= n
	return n, nil
}
