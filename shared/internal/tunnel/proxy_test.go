package tunnel

import (
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"time"
)

func TestDialProxyCancelDuringHandshake(t *testing.T) {
	listener, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	_ = listener.SetDeadline(time.Now().Add(3 * time.Second))
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	result := make(chan error, 1)
	go func() {
		conn, err := DialProxy(ctx, Proxy{Type: SOCKS5, Address: listener.Addr().String()}, "example.test:443")
		if conn != nil {
			_ = conn.Close()
		}
		result <- err
	}()
	peer, err := listener.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	_ = peer.SetDeadline(time.Now().Add(3 * time.Second))
	var greeting [3]byte
	if _, err := io.ReadFull(peer, greeting[:]); err != nil {
		t.Fatal(err)
	}
	cancel()
	if err := <-result; !errors.Is(err, context.Canceled) {
		t.Fatalf("DialProxy error = %v, want context cancellation", err)
	}
	if _, err := peer.Read(greeting[:]); !errors.Is(err, io.EOF) {
		t.Fatalf("proxy connection should be closed, got %v", err)
	}
}

func TestSOCKS5DistinguishesAuthenticationAndDestinationFailure(t *testing.T) {
	for _, tc := range []struct {
		method byte
		want   error
	}{
		{0xff, ErrProxyAuth},
		{0, ErrProxyDestination},
	} {
		t.Run(tc.want.Error(), func(t *testing.T) {
			client, proxy := net.Pipe()
			defer client.Close()
			defer proxy.Close()
			deadline := time.Now().Add(time.Second)
			_ = client.SetDeadline(deadline)
			_ = proxy.SetDeadline(deadline)
			done := make(chan error, 1)
			go func() {
				defer proxy.Close()
				var greeting [3]byte
				if _, err := io.ReadFull(proxy, greeting[:]); err != nil {
					done <- err
					return
				}
				if _, err := proxy.Write([]byte{5, tc.method}); err != nil || tc.method != 0 {
					done <- err
					return
				}
				var request [10]byte // SOCKS5 CONNECT with an IPv4 destination.
				if _, err := io.ReadFull(proxy, request[:]); err != nil {
					done <- err
					return
				}
				// The client handles a refusal as soon as it reads the reply header.
				_, err := proxy.Write([]byte{5, 5, 0, 1})
				done <- err
			}()
			err := socks5Connect(client, "127.0.0.1", 443, "", "")
			_ = client.Close()
			if peerErr := <-done; peerErr != nil {
				t.Fatal(peerErr)
			}
			if !errors.Is(err, tc.want) {
				t.Fatalf("got %v, want %v", err, tc.want)
			}
		})
	}
}
