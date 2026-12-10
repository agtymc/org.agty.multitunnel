package main

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"org.agty.multitunnel/internal/mux"
	"org.agty.multitunnel/internal/protocol"
	"org.agty.multitunnel/internal/tunnel"
)

func TestStreamsOverMultipleProxyTunnels(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	pool := testEgressPool(t, egressConfig{})
	address, config, _ := startLoopbackServer(t, pool.openStream)
	destination := echoDestination(t, ctx, 4)
	var session tunnel.ClientSession
	var links sync.WaitGroup
	defer func() {
		cancel()
		links.Wait()
	}()
	for i := 0; i < 3; i++ {
		proxy := startTestProxy(t, address, tunnel.SOCKS5, i == 0)
		conn, err := connectTestTunnel(ctx, proxy, config)
		if err != nil {
			t.Fatal(err)
		}
		id, err := session.Register(ctx, conn, []byte(testToken))
		if err != nil {
			_ = conn.Close()
			t.Fatal(err)
		}
		links.Add(1)
		go func() {
			defer links.Done()
			_ = session.RunLink(ctx, conn, id)
			_ = conn.Close()
		}()
	}

	// This stream fills its receive window before the application starts reading.
	slow, err := session.Open(ctx, destination)
	if err != nil {
		t.Fatal(err)
	}
	slowData := bytes.Repeat([]byte("slow stream payload"), 65536)
	slowSent := writeAndHalfClose(slow, slowData)
	var workers sync.WaitGroup
	for i := 0; i < 3; i++ {
		workers.Add(1)
		go func(i int) {
			defer workers.Done()
			stream, err := session.Open(ctx, destination)
			if err != nil {
				t.Errorf("open stream %d: %v", i, err)
				return
			}
			defer stream.Close()
			payload := bytes.Repeat([]byte{byte(i), 13, 37, 255}, 140000)
			sent := writeAndHalfClose(stream, payload)
			data, err := io.ReadAll(stream)
			if writeErr := <-sent; err != nil || writeErr != nil || !bytes.Equal(data, payload) {
				t.Errorf("stream %d: got %d bytes, read error %v, write error %v", i, len(data), err, writeErr)
			}
		}(i)
	}
	workers.Wait()
	slowReply, err := io.ReadAll(slow)
	if writeErr := <-slowSent; err != nil || writeErr != nil || !bytes.Equal(slowReply, slowData) {
		t.Fatalf("slow stream: got %d bytes, read error %v, write error %v", len(slowReply), err, writeErr)
	}
	if _, err := session.Open(ctx, "missing-port.test"); err == nil {
		t.Fatal("an invalid destination was accepted")
	} else {
		var openErr *mux.OpenError
		if !errors.As(err, &openErr) || openErr.Status != mux.OpenBadAddress {
			t.Fatalf("invalid destination: got %v", err)
		}
	}
}

func TestStreamSurvivesAllTunnelsDisconnecting(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	pool := testEgressPool(t, egressConfig{})
	address, config, registry := startLoopbackServer(t, pool.openStream)
	destination := echoDestination(t, ctx, 1)
	var session tunnel.ClientSession
	var links sync.WaitGroup
	defer func() {
		cancel()
		links.Wait()
	}()
	attach := func() (*tunnel.ClientConn, protocol.SessionID, <-chan struct{}) {
		t.Helper()
		proxy := startTestProxy(t, address, tunnel.SOCKS5, false)
		conn, err := connectTestTunnel(ctx, proxy, config)
		if err != nil {
			t.Fatal(err)
		}
		id, err := session.Register(ctx, conn, []byte(testToken))
		if err != nil {
			t.Fatal(err)
		}
		done := make(chan struct{})
		links.Add(1)
		go func() {
			defer close(done)
			defer links.Done()
			_ = session.RunLink(ctx, conn, id)
			_ = conn.Close()
		}()
		return conn, id, done
	}
	conn, id, done := attach()
	stream, err := session.Open(ctx, destination)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	if _, err := io.WriteString(stream, "before"); err != nil {
		t.Fatal(err)
	}
	var prefix [6]byte
	if _, err := io.ReadFull(stream, prefix[:]); err != nil || string(prefix[:]) != "before" {
		t.Fatalf("before disconnect: %q, %v", prefix, err)
	}
	_ = conn.Close()
	<-done
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for {
		registry.mu.Lock()
		idle := registry.idle[id] != nil
		registry.mu.Unlock()
		if idle {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("server did not enter the recovery period")
		case <-ticker.C:
		}
	}
	payload := bytes.Repeat([]byte("after"), 60000)
	sent := writeAndHalfClose(stream, payload)
	_, restored, _ := attach()
	if restored != id {
		t.Fatal("the replacement tunnel got a different session ID")
	}
	data, err := io.ReadAll(stream)
	if writeErr := <-sent; err != nil || writeErr != nil || !bytes.Equal(data, payload) {
		t.Fatalf("after reconnect: got %d bytes, read error %v, write error %v", len(data), err, writeErr)
	}
}

func writeAndHalfClose(stream *mux.Stream, payload []byte) <-chan error {
	done := make(chan error, 1)
	go func() {
		_, err := stream.Write(payload)
		if err == nil {
			err = stream.CloseWrite()
		}
		done <- err
	}()
	return done
}

func echoDestination(t *testing.T, ctx context.Context, expected int) string {
	t.Helper()
	listener, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		var peers sync.WaitGroup
		defer peers.Wait()
		for i := 0; i < expected; i++ {
			conn, err := listener.AcceptTCP()
			if err != nil {
				return
			}
			peers.Add(1)
			go func() {
				defer peers.Done()
				defer conn.Close()
				if deadline, ok := ctx.Deadline(); ok {
					_ = conn.SetDeadline(deadline)
				}
				_, _ = io.Copy(conn, conn)
				_ = conn.CloseWrite()
			}()
		}
	}()
	t.Cleanup(func() {
		_ = listener.Close()
		<-done
	})
	return listener.Addr().String()
}
