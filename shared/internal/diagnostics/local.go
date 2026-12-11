package diagnostics

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"syscall"
	"time"

	"org.agty.multitunnel/internal/logging"
	"org.agty.multitunnel/internal/mux"
)

type Provider struct {
	State func() Snapshot
	Log   string
}

func (provider Provider) Logs(ctx context.Context, query logging.Query) (logging.Page, error) {
	return logging.ReadPage(ctx, provider.Log, query)
}

type LocalAPI struct {
	Client Provider
	Server OpenRemote
	Ping   func(context.Context) ([]mux.PingStats, error)
	Speed  *SpeedTest
}

func (api LocalAPI) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/v1/quality/ping" {
		api.servePing(w, r)
		return
	}
	if r.URL.Path == "/v1/quality/speed" {
		api.serveSpeed(w, r)
		return
	}
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		writeError(w, http.StatusMethodNotAllowed, "expected GET")
		return
	}
	side := r.URL.Query().Get("side")
	if side != "" && side != "client" && side != "server" {
		writeError(w, http.StatusBadRequest, "side must be client or server")
		return
	}
	switch r.URL.Path {
	case "/v1/state":
		if side == "server" {
			api.serveRemote(w, r, Request{Op: "state"})
		} else {
			writeJSON(w, http.StatusOK, api.Client.State())
		}
	case "/v1/logs":
		query, err := parseQuery(r)
		if err != nil {
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
		if side == "server" {
			api.serveRemote(w, r, Request{Op: "logs", Log: query})
			return
		}
		page, err := api.Client.Logs(r.Context(), query)
		if errors.Is(err, logging.ErrLogQuery) {
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
		if err != nil {
			writeError(w, http.StatusServiceUnavailable, "journal is unavailable")
			return
		}
		writeJSON(w, http.StatusOK, page)
	default:
		writeError(w, http.StatusNotFound, "unknown diagnostics endpoint")
	}
}

func (api LocalAPI) servePing(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeError(w, http.StatusMethodNotAllowed, "expected POST")
		return
	}
	if api.Ping == nil {
		writeError(w, http.StatusServiceUnavailable, "ping is unavailable")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 25*time.Second)
	defer cancel()
	result, err := api.Ping(ctx)
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "ping requires a reachable tunnel")
		return
	}
	writeJSON(w, http.StatusOK, PingReport{At: time.Now().UTC(), Tunnels: result})
}

func (api LocalAPI) serveSpeed(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeError(w, http.StatusMethodNotAllowed, "expected POST")
		return
	}
	if api.Speed == nil {
		writeError(w, http.StatusServiceUnavailable, "speed test is unavailable")
		return
	}
	var bytes int64
	if value := r.URL.Query().Get("bytes"); value != "" {
		var err error
		bytes, err = strconv.ParseInt(value, 10, 64)
		if err != nil {
			writeError(w, http.StatusBadRequest, "invalid byte limit")
			return
		}
	}
	result, err := api.Speed.Run(r.Context(), bytes)
	switch {
	case err == nil:
		writeJSON(w, http.StatusOK, result)
	case errors.Is(err, ErrSpeedSize):
		writeError(w, http.StatusBadRequest, ErrSpeedSize.Error())
	case errors.Is(err, ErrSpeedBusy):
		writeError(w, http.StatusConflict, ErrSpeedBusy.Error())
	case errors.Is(err, context.DeadlineExceeded):
		writeError(w, http.StatusGatewayTimeout, "speed test timed out")
	default:
		writeError(w, http.StatusServiceUnavailable, "speed test could not complete")
	}
}

func (api LocalAPI) serveRemote(w http.ResponseWriter, r *http.Request, request Request) {
	if api.Server == nil {
		writeError(w, http.StatusServiceUnavailable, ErrRemoteUnavailable.Error())
		return
	}
	response, err := CallRemote(r.Context(), api.Server, request)
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, ErrRemoteUnavailable.Error())
		return
	}
	if request.Op == "state" && response.State != nil {
		writeJSON(w, http.StatusOK, response.State)
		return
	}
	if request.Op == "logs" && response.Logs != nil {
		writeJSON(w, http.StatusOK, response.Logs)
		return
	}
	writeError(w, http.StatusBadGateway, "unexpected server diagnostics response")
}

func parseQuery(r *http.Request) (logging.Query, error) {
	values := r.URL.Query()
	q := logging.Query{Level: values.Get("level"), Cursor: values.Get("cursor")}
	var err error
	if value := values.Get("limit"); value != "" {
		q.Limit, err = strconv.Atoi(value)
		if err != nil {
			return q, fmt.Errorf("invalid limit")
		}
	}
	if value := values.Get("since"); value != "" {
		q.Since, err = time.Parse(time.RFC3339Nano, value)
		if err != nil {
			return q, fmt.Errorf("since must be an RFC3339 timestamp")
		}
	}
	return q, nil
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func writeError(w http.ResponseWriter, status int, reason string) {
	writeJSON(w, status, map[string]string{"error": reason})
}

func SocketPath(configured, base string) string {
	if configured != "" {
		if !filepath.IsAbs(configured) {
			return filepath.Join(base, configured)
		}
		return configured
	}
	if runtime := os.Getenv("XDG_RUNTIME_DIR"); filepath.IsAbs(runtime) {
		return filepath.Join(runtime, "multitunnel", "client.sock")
	}
	return filepath.Join(os.TempDir(), fmt.Sprintf("multitunnel-%d", os.Geteuid()), "client.sock")
}

type LocalServer struct {
	server   *http.Server
	listener *net.UnixListener
	lock     *os.File
	stop     func() bool
	done     chan error
	close    sync.Once
	closeErr error
}

func ListenLocal(ctx context.Context, path string, handler http.Handler) (*LocalServer, error) {
	listener, lock, err := listenPrivateSocket(path)
	if err != nil {
		return nil, err
	}
	s := &LocalServer{
		server: &http.Server{Handler: handler, ReadHeaderTimeout: 4 * time.Second, IdleTimeout: 30 * time.Second, MaxHeaderBytes: 8 * 1024,
			BaseContext: func(net.Listener) context.Context { return ctx }},
		listener: listener, lock: lock, done: make(chan error, 1),
	}
	s.stop = context.AfterFunc(ctx, func() { _ = s.server.Close() })
	go func() { s.done <- s.server.Serve(listener) }()
	return s, nil
}

func (s *LocalServer) Close() error {
	s.close.Do(func() {
		s.stop()
		err := s.server.Close()
		serveErr := <-s.done
		if !errors.Is(serveErr, http.ErrServerClosed) && !errors.Is(serveErr, net.ErrClosed) {
			err = errors.Join(err, serveErr)
		}
		_ = s.listener.Close() // Unlink the socket before releasing the ownership lock.
		s.closeErr = errors.Join(err, s.lock.Close())
	})
	return s.closeErr
}

func listenPrivateSocket(path string) (*net.UnixListener, *os.File, error) {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, nil, err
	}
	info, err := os.Lstat(dir)
	if err != nil {
		return nil, nil, err
	}
	if !info.IsDir() || uint64(info.Sys().(*syscall.Stat_t).Uid) != uint64(os.Geteuid()) || info.Mode().Perm()&0o077 != 0 {
		return nil, nil, fmt.Errorf("diagnostics socket directory must be private and owned by the client user: %s", dir)
	}
	lock, err := os.OpenFile(path+".lock", os.O_CREATE|os.O_RDWR|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0o600)
	if err != nil {
		return nil, nil, err
	}
	listener, err := bindPrivateSocket(path, lock)
	if err != nil {
		_ = lock.Close()
		return nil, nil, err
	}
	return listener, lock, nil
}

func bindPrivateSocket(path string, lock *os.File) (*net.UnixListener, error) {
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return nil, fmt.Errorf("diagnostics socket already in use: %w", err)
	}
	if info, err := os.Lstat(path); err == nil {
		if info.Mode()&os.ModeSocket == 0 {
			return nil, fmt.Errorf("diagnostics path already exists and is not a socket")
		}
		conn, dialErr := net.DialTimeout("unix", path, 100*time.Millisecond)
		if dialErr == nil {
			_ = conn.Close()
			return nil, fmt.Errorf("diagnostics socket already in use")
		}
		if !errors.Is(dialErr, syscall.ECONNREFUSED) {
			return nil, dialErr
		}
		if err := os.Remove(path); err != nil {
			return nil, err
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	listener, err := net.ListenUnix("unix", &net.UnixAddr{Name: path, Net: "unix"})
	if err != nil {
		return nil, err
	}
	if err := os.Chmod(path, 0o600); err != nil {
		_ = listener.Close()
		return nil, err
	}
	return listener, nil
}

func LocalHTTPClient(path string) *http.Client {
	dialer := &net.Dialer{Timeout: 3 * time.Second}
	return &http.Client{Timeout: 40 * time.Second, Transport: &http.Transport{
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			conn, err := dialer.DialContext(ctx, "unix", path)
			if err != nil {
				return nil, err
			}
			if err := verifyPeerUID(conn.(*net.UnixConn), uint32(os.Geteuid())); err != nil {
				_ = conn.Close()
				return nil, err
			}
			return conn, nil
		},
	}}
}
