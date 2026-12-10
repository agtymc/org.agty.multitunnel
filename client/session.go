package main

import (
	"context"
	"crypto/tls"
	"errors"
	"log/slog"
	"strconv"
	"sync"
	"time"

	"org.agty.multitunnel/internal/frontend"
	"org.agty.multitunnel/internal/tunnel"
)

const (
	connectTimeout = 30 * time.Second
	retryDelay     = 3 * time.Second
)

func runClient(parent context.Context, cfg config, tlsConfig *tls.Config, dialer tunnelDialer, state *clientState) error {
	listeners, err := frontend.Listen(cfg.SOCKSHTTPProxy)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	localDone := make(chan error, 1)
	go func() {
		localDone <- frontend.Serve(ctx, listeners, cfg.SOCKSHTTPProxy, state.session.Open)
		cancel()
	}()
	var workers sync.WaitGroup
	for i, proxy := range cfg.Tunnels {
		workers.Add(1)
		go func(index int, proxy tunnelConfig) {
			defer workers.Done()
			for ctx.Err() == nil {
				state.set(index, "connecting")
				slog.Debug("connecting tunnel", "tunnel", index, "proxy_type", proxy.Type)
				err := runTunnel(ctx, cfg, proxy, tlsConfig, dialer, state, index)
				if ctx.Err() != nil {
					return
				}
				if errors.Is(err, tunnel.ErrAuthentication) {
					state.set(index, "authentication_failed")
					slog.Error("tunnel authentication failed", "tunnel", index, "error", err)
					return
				}
				state.set(index, "retrying")
				slog.Warn("tunnel closed; retrying", "tunnel", index, "error", err)
				timer := time.NewTimer(retryDelay)
				select {
				case <-ctx.Done():
					timer.Stop()
				case <-timer.C:
				}
			}
		}(i+1, proxy)
	}
	workers.Wait()
	cancel()
	if err := <-localDone; err != nil {
		return err
	}
	if parent.Err() == nil {
		return tunnel.ErrAuthentication
	}
	return nil
}

func runTunnel(ctx context.Context, cfg config, proxy tunnelConfig, tlsConfig *tls.Config, dialer tunnelDialer, state *clientState, index int) error {
	connectCtx, cancel := context.WithTimeout(ctx, connectTimeout)
	defer cancel()
	raw, err := dialer.DialContext(connectCtx, proxy, cfg.ServerAddress)
	if err != nil {
		return err
	}
	defer raw.Close()
	conn, err := tunnel.SecureClient(connectCtx, raw, tlsConfig)
	if err != nil {
		return err
	}
	id, err := state.session.Register(connectCtx, conn, []byte(cfg.Token))
	cancel()
	if err != nil {
		return err
	}
	slog.Info("tunnel registered", "tunnel", index)
	state.set(index, "registered")
	return state.session.RunNamedLink(ctx, conn, id, strconv.Itoa(index))
}
