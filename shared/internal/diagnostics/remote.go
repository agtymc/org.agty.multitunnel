package diagnostics

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"sync/atomic"
	"time"

	"org.agty.multitunnel/internal/logging"
	"org.agty.multitunnel/internal/mux"
)

const (
	Version           = 1
	maxRequest        = 8 * 1024
	maxResponse       = 512 * 1024
	requestTimeout    = 20 * time.Second
	concurrentQueries = 8
)

var ErrRemoteUnavailable = errors.New("server diagnostics is unavailable")

type OpenRemote func(context.Context) (*mux.Stream, error)

type Request struct {
	Version   int           `json:"version"`
	Op        string        `json:"op"`
	Log       logging.Query `json:"log,omitempty"`
	Direction string        `json:"direction,omitempty"`
	Bytes     int64         `json:"bytes,omitempty"`
}

type Response struct {
	Version int           `json:"version"`
	Error   string        `json:"error,omitempty"`
	State   *Snapshot     `json:"state,omitempty"`
	Logs    *logging.Page `json:"logs,omitempty"`
	Ready   bool          `json:"ready,omitempty"`
	Speed   *SpeedSample  `json:"speed,omitempty"`
}

type RemoteServer struct {
	queries   chan struct{}
	speedBusy atomic.Bool
}

func NewRemoteServer() *RemoteServer {
	return &RemoteServer{queries: make(chan struct{}, concurrentQueries)}
}

// Open starts one diagnostics exchange. The connection is connected only to
// this provider and is carried over an already authenticated session.
func (server *RemoteServer) Open(parent context.Context, provider Provider) (net.Conn, error) {
	select {
	case server.queries <- struct{}{}:
	default:
		return nil, &mux.OpenError{Status: mux.OpenFailed}
	}
	stream, handler := net.Pipe()
	go func() {
		defer func() { <-server.queries }()
		defer handler.Close()
		ctx, cancel := context.WithTimeout(parent, requestTimeout)
		defer cancel()
		stop := context.AfterFunc(ctx, func() { _ = handler.Close() })
		defer stop()
		var req Request
		if err := readMessage(handler, maxRequest, &req); err != nil {
			return
		}
		if req.Version == Version && req.Op == "speed" {
			if !mux.IsSpeedTest(ctx) {
				_ = writeMessage(handler, maxResponse, Response{Version: Version, Error: "speed test requires its background stream"})
				return
			}
			server.serveSpeed(handler, req)
			return
		}
		response := provider.respond(ctx, req)
		if err := writeMessage(handler, maxResponse, response); errors.Is(err, errMessageTooLarge) {
			_ = writeMessage(handler, maxResponse, Response{Version: Version, Error: "diagnostic response exceeds limit"})
		}
	}()
	return stream, nil
}

func (provider Provider) respond(ctx context.Context, req Request) Response {
	result := Response{Version: Version}
	if req.Version != Version {
		result.Error = "unsupported diagnostics version"
		return result
	}
	switch req.Op {
	case "state":
		state := provider.State()
		result.State = &state
	case "logs":
		page, err := provider.Logs(ctx, req.Log)
		if errors.Is(err, logging.ErrLogQuery) {
			result.Error = err.Error()
		} else if err != nil {
			result.Error = "journal is unavailable"
		} else {
			result.Logs = &page
		}
	default:
		result.Error = "unknown diagnostics operation"
	}
	return result
}

func CallRemote(ctx context.Context, open OpenRemote, req Request) (Response, error) {
	ctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	stream, err := open(ctx)
	if err != nil {
		return Response{}, fmt.Errorf("%w: %w", ErrRemoteUnavailable, err)
	}
	defer stream.Close()
	stop := context.AfterFunc(ctx, func() { _ = stream.Close() })
	defer stop()
	req.Version = Version
	if err := writeMessage(stream, maxRequest, req); err != nil {
		return Response{}, err
	}
	var response Response
	if err := readMessage(stream, maxResponse, &response); err != nil {
		return Response{}, err
	}
	if response.Version != Version {
		return Response{}, fmt.Errorf("unsupported diagnostics response version")
	}
	if response.Error != "" {
		return Response{}, errors.New(response.Error)
	}
	return response, nil
}

var errMessageTooLarge = errors.New("diagnostics message exceeds limit")

func readMessage(reader io.Reader, limit uint32, value any) error {
	var size [4]byte
	if _, err := io.ReadFull(reader, size[:]); err != nil {
		return err
	}
	length := binary.BigEndian.Uint32(size[:])
	if length == 0 || length > limit {
		return errMessageTooLarge
	}
	data := make([]byte, int(length))
	if _, err := io.ReadFull(reader, data); err != nil {
		return err
	}
	return json.Unmarshal(data, value)
}

func writeMessage(writer io.Writer, limit int, value any) error {
	data, err := json.Marshal(value)
	if err != nil {
		return err
	}
	if len(data) > limit {
		return errMessageTooLarge
	}
	var size [4]byte
	binary.BigEndian.PutUint32(size[:], uint32(len(data)))
	if n, err := writer.Write(size[:]); err != nil {
		return err
	} else if n != len(size) {
		return io.ErrShortWrite
	}
	if n, err := writer.Write(data); err != nil {
		return err
	} else if n != len(data) {
		return io.ErrShortWrite
	}
	return nil
}
