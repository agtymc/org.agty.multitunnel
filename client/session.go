package main

import (
	"context"
	"crypto/tls"
	"errors"
	"log/slog"
	"sync"
	"time"

	"org.agty.multitunnel/internal/frontend"
	"org.agty.multitunnel/internal/tunnel"
)

const (
	connectTimeout = 30 * time.Second
	retryDelay     = 3 * time.Second
)

func runClient(parent context.Context, cfg config, tlsConfig *tls.Config, dialer tunnelDialer) error {
	var session tunnel.ClientSession
	listeners, err := frontend.Listen(cfg.SOCKSHTTPProxy)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	localDone := make(chan error, 1)
	go func() {
		localDone <- frontend.Serve(ctx, listeners, cfg.SOCKSHTTPProxy, session.Open)
		cancel()
	}()
	var workers sync.WaitGroup
	for i, proxy := range cfg.Tunnels {
		workers.Add(1)
		go func(index int, proxy tunnelConfig) {
			defer workers.Done()
			for ctx.Err() == nil {
				err := runTunnel(ctx, cfg, proxy, tlsConfig, dialer, &session, index)
				if ctx.Err() != nil {
					return
				}
				if errors.Is(err, tunnel.ErrAuthentication) {
					slog.Error("tunnel authentication failed", "tunnel", index, "error", err)
					return
				}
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

func runTunnel(ctx context.Context, cfg config, proxy tunnelConfig, tlsConfig *tls.Config, dialer tunnelDialer, session *tunnel.ClientSession, index int) error {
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
	id, err := session.Register(connectCtx, conn, []byte(cfg.Token))
	cancel()
	if err != nil {
		return err
	}
	slog.Info("tunnel registered", "tunnel", index)
	return session.RunLink(ctx, conn, id)
}
