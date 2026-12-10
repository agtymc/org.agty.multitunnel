package diagnostics

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"org.agty.multitunnel/internal/mux"
	"org.agty.multitunnel/internal/protocol"
)

func TestDiagnosticsUsesReservedStreamAndWorksWithOlderPeer(t *testing.T) {
	for _, enabled := range []bool{true, false} {
		name := "unsupported"
		if enabled {
			name = "enabled"
		}
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			id := protocol.SessionID{1}
			client := mux.NewSession(ctx, id, nil)
			var forwarded atomic.Bool
			normal := func(context.Context, string) (net.Conn, error) {
				forwarded.Store(true)
				return nil, errors.New("must not dial the egress")
			}
			var control mux.Opener
			if enabled {
				remote := NewRemoteServer()
				control = func(ctx context.Context, _ string) (net.Conn, error) {
					return remote.Open(ctx, Provider{State: func() Snapshot { return Snapshot{Side: "server"} }})
				}
			}
			server := mux.NewSessionWithDiagnostics(ctx, id, normal, control)
			a, b := net.Pipe()
			done := make(chan struct{}, 2)
			go func() { _ = client.RunLink(ctx, a, false); done <- struct{}{} }()
			go func() { _ = server.RunLink(ctx, b, false); done <- struct{}{} }()
			defer func() { cancel(); <-done; <-done }()
			response, err := CallRemote(ctx, client.OpenDiagnostics, Request{Op: "state"})
			if enabled && (err != nil || response.State == nil || response.State.Side != "server") {
				t.Fatalf("remote state: %+v, %v", response, err)
			}
			if !enabled && !errors.Is(err, ErrRemoteUnavailable) {
				t.Fatalf("old server: %v", err)
			}
			if forwarded.Load() {
				t.Fatal("diagnostics reached regular egress")
			}
		})
	}
}
