package main

import (
	"context"
	"net"

	"org.agty.multitunnel/internal/diagnostics"
	"org.agty.multitunnel/internal/mux"
)

func newServerDiagnostics(egress *egressPool, logPath string) func(func() mux.Snapshot) mux.Opener {
	system := diagnostics.NewSampler()
	return func(snapshot func() mux.Snapshot) mux.Opener {
		remote := diagnostics.NewRemoteServer()
		provider := diagnostics.Provider{Log: logPath, State: func() diagnostics.Snapshot {
			return diagnostics.Snapshot{Side: "server", System: system.Sample(), Connection: snapshot(), Egress: egress.diagnostics()}
		}}
		return func(ctx context.Context, _ string) (net.Conn, error) {
			return remote.Open(ctx, provider)
		}
	}
}
