// Package frontend exposes a multiplexed session as local SOCKS5 and HTTP proxies.
package frontend

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"sync"
	"time"

	"org.agty.multitunnel/internal/mux"
)

const (
	localHandshakeTimeout = 10 * time.Second
	localOpenTimeout      = 35 * time.Second
	localConnectionLimit  = 128
)

type openStream func(context.Context, string) (*mux.Stream, error)

type Config struct {
	Address    string `json:"address"`
	SOCKS5Port uint16 `json:"socks5_port"`
	HTTPPort   uint16 `json:"http_port"`
	Login      string `json:"login"`
	Password   string `json:"password"`
}

type Listeners struct {
	SOCKS net.Listener
	HTTP  net.Listener
}

func Listen(cfg Config) (Listeners, error) {
	socks, err := net.Listen("tcp", net.JoinHostPort(cfg.Address, strconv.Itoa(int(cfg.SOCKS5Port))))
	if err != nil {
		return Listeners{}, fmt.Errorf("listen SOCKS5: %w", err)
	}
	httpListener, err := net.Listen("tcp", net.JoinHostPort(cfg.Address, strconv.Itoa(int(cfg.HTTPPort))))
	if err != nil {
		_ = socks.Close()
		return Listeners{}, fmt.Errorf("listen HTTP proxy: %w", err)
	}
	return Listeners{SOCKS: socks, HTTP: httpListener}, nil
}

func Serve(parent context.Context, listeners Listeners, cfg Config, open openStream) error {
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	defer listeners.HTTP.Close()
	defer listeners.SOCKS.Close()
	frontend := newHTTPProxy(ctx, cfg, open)
	defer frontend.transport.CloseIdleConnections()
	server := &http.Server{
		Handler: frontend, ReadHeaderTimeout: localHandshakeTimeout, IdleTimeout: 45 * time.Second, MaxHeaderBytes: 64 * 1024,
		BaseContext: func(net.Listener) context.Context { return ctx },
	}
	stop := context.AfterFunc(ctx, func() {
		_ = listeners.SOCKS.Close()
		_ = server.Close()
	})
	defer stop()
	results := make(chan error, 2)
	go func() { results <- serveSOCKS5(ctx, listeners.SOCKS, cfg, open) }()
	go func() {
		err := server.Serve(listeners.HTTP)
		if errors.Is(err, http.ErrServerClosed) || ctx.Err() != nil {
			err = nil
		}
		results <- err
	}()
	slog.Info("local proxies listening", "socks5", listeners.SOCKS.Addr(), "http", listeners.HTTP.Addr())
	first := <-results
	cancel()
	return errors.Join(first, <-results)
}

func serveSOCKS5(ctx context.Context, listener net.Listener, cfg Config, open openStream) error {
	ctx, cancel := context.WithCancel(ctx)
	slots := make(chan struct{}, localConnectionLimit)
	var workers sync.WaitGroup
	defer func() {
		cancel()
		workers.Wait()
	}()
	for {
		conn, err := listener.Accept()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		select {
		case slots <- struct{}{}:
		default:
			_ = conn.Close()
			continue
		}
		workers.Add(1)
		go func() {
			defer workers.Done()
			defer func() { <-slots }()
			defer conn.Close()
			stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
			defer stop()
			handleSOCKS5(ctx, conn, cfg, open)
		}()
	}
}

func credentialsMatch(actualLogin, actualPassword string, cfg Config) bool {
	login := sha256.Sum256([]byte(actualLogin))
	wantLogin := sha256.Sum256([]byte(cfg.Login))
	password := sha256.Sum256([]byte(actualPassword))
	wantPassword := sha256.Sum256([]byte(cfg.Password))
	return subtle.ConstantTimeCompare(login[:], wantLogin[:])&subtle.ConstantTimeCompare(password[:], wantPassword[:]) == 1
}

func streamStatus(err error) mux.OpenStatus {
	var failure *mux.OpenError
	switch {
	case errors.As(err, &failure):
		return failure.Status
	case errors.Is(err, context.DeadlineExceeded):
		return mux.OpenTimeout
	default:
		return mux.OpenFailed
	}
}
