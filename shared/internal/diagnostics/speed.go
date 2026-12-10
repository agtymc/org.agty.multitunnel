package diagnostics

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"sync/atomic"
	"time"
)

const (
	minSpeedBytes         = 64 * 1024
	defaultSpeedBytes     = 512 * 1024
	maxSpeedBytes         = 8 * 1024 * 1024
	speedDirectionTimeout = 15 * time.Second
)

var (
	ErrSpeedBusy = errors.New("a speed test is already running")
	ErrSpeedSize = errors.New("speed test requires 65536–8388608 bytes per direction")
)

type SpeedSample struct {
	Direction    string  `json:"direction"`
	Bytes        int64   `json:"bytes"`
	Milliseconds float64 `json:"milliseconds"`
	Megabits     float64 `json:"megabits_per_second"`
}

type SpeedReport struct {
	At       time.Time   `json:"at"`
	Download SpeedSample `json:"download"`
	Upload   SpeedSample `json:"upload"`
}

type SpeedTest struct {
	busy atomic.Bool
	open OpenRemote
}

func NewSpeedTest(open OpenRemote) *SpeedTest { return &SpeedTest{open: open} }

func (test *SpeedTest) Run(ctx context.Context, bytes int64) (SpeedReport, error) {
	if bytes == 0 {
		bytes = defaultSpeedBytes
	}
	if !validSpeedSize(bytes) {
		return SpeedReport{}, ErrSpeedSize
	}
	if !test.busy.CompareAndSwap(false, true) {
		return SpeedReport{}, ErrSpeedBusy
	}
	defer test.busy.Store(false)
	down, err := test.measure(ctx, "download", bytes)
	if err != nil {
		return SpeedReport{}, fmt.Errorf("download: %w", err)
	}
	up, err := test.measure(ctx, "upload", bytes)
	if err != nil {
		return SpeedReport{}, fmt.Errorf("upload: %w", err)
	}
	return SpeedReport{At: time.Now().UTC(), Download: down, Upload: up}, nil
}

func validSpeedSize(bytes int64) bool { return bytes >= minSpeedBytes && bytes <= maxSpeedBytes }

func (test *SpeedTest) measure(parent context.Context, direction string, bytes int64) (_ SpeedSample, err error) {
	ctx, cancel := context.WithTimeout(parent, speedDirectionTimeout)
	defer func() {
		if err != nil && ctx.Err() != nil {
			err = ctx.Err()
		}
		cancel()
	}()
	stream, err := test.open(ctx)
	if err != nil {
		return SpeedSample{}, err
	}
	defer stream.Close()
	stop := context.AfterFunc(ctx, func() { _ = stream.Close() })
	defer stop()
	if err := writeMessage(stream, maxRequest, Request{Version: Version, Op: "speed", Direction: direction, Bytes: bytes}); err != nil {
		return SpeedSample{}, err
	}
	var handshake Response
	if err := readMessage(stream, maxResponse, &handshake); err != nil {
		return SpeedSample{}, err
	}
	if handshake.Version != Version || !handshake.Ready {
		if handshake.Error != "" {
			return SpeedSample{}, errors.New(handshake.Error)
		}
		return SpeedSample{}, errors.New("unexpected speed test response")
	}
	start := time.Now()
	if direction == "download" {
		_, err = io.CopyN(io.Discard, stream, bytes)
	} else {
		_, err = io.CopyN(stream, zeroBytes{}, bytes)
	}
	elapsed := time.Since(start)
	if err != nil {
		return SpeedSample{}, err
	}
	var response Response
	if err := readMessage(stream, maxResponse, &response); err != nil {
		return SpeedSample{}, err
	}
	if response.Version != Version || response.Speed == nil || response.Speed.Bytes != bytes || response.Speed.Direction != direction || response.Speed.Milliseconds <= 0 {
		return SpeedSample{}, errors.New("incomplete speed test result")
	}
	if direction == "download" {
		return speedSample(direction, bytes, elapsed), nil
	}
	return *response.Speed, nil
}

func (server *RemoteServer) serveSpeed(conn net.Conn, req Request) {
	if !validSpeedSize(req.Bytes) || (req.Direction != "download" && req.Direction != "upload") {
		_ = writeMessage(conn, maxResponse, Response{Version: Version, Error: "invalid speed test request"})
		return
	}
	if !server.speedBusy.CompareAndSwap(false, true) {
		_ = writeMessage(conn, maxResponse, Response{Version: Version, Error: ErrSpeedBusy.Error()})
		return
	}
	defer server.speedBusy.Store(false)
	if err := conn.SetDeadline(time.Now().Add(speedDirectionTimeout)); err != nil {
		return
	}
	if err := writeMessage(conn, maxResponse, Response{Version: Version, Ready: true}); err != nil {
		return
	}
	start := time.Now()
	var err error
	if req.Direction == "upload" {
		_, err = io.CopyN(io.Discard, conn, req.Bytes)
	} else {
		_, err = io.CopyN(conn, zeroBytes{}, req.Bytes)
	}
	if err == nil {
		result := speedSample(req.Direction, req.Bytes, time.Since(start))
		_ = writeMessage(conn, maxResponse, Response{Version: Version, Speed: &result})
	}
}

func speedSample(direction string, bytes int64, elapsed time.Duration) SpeedSample {
	return SpeedSample{Direction: direction, Bytes: bytes, Milliseconds: float64(elapsed) / float64(time.Millisecond), Megabits: 8 * float64(bytes) / elapsed.Seconds() / 1e6}
}

type zeroBytes struct{}

func (zeroBytes) Read(p []byte) (int, error) {
	clear(p)
	return len(p), nil
}
