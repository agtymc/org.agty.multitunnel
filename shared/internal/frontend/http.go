package frontend

import (
	"bufio"
	"context"
	"encoding/base64"
	"io"
	"net"
	"net/http"
	"strings"
	"time"

	"org.agty.multitunnel/internal/mux"
	"org.agty.multitunnel/internal/tunnel"
)

type httpProxy struct {
	ctx       context.Context
	config    Config
	open      openStream
	transport *http.Transport
	slots     chan struct{}
}

func newHTTPProxy(ctx context.Context, cfg Config, open openStream) *httpProxy {
	proxy := &httpProxy{ctx: ctx, config: cfg, open: open, slots: make(chan struct{}, localConnectionLimit)}
	proxy.transport = &http.Transport{
		DisableCompression: true, DisableKeepAlives: true, ResponseHeaderTimeout: 30 * time.Second,
		ExpectContinueTimeout: time.Second, MaxResponseHeaderBytes: 64 * 1024,
		DialContext: func(ctx context.Context, _, target string) (net.Conn, error) {
			stream, err := proxy.openTimed(ctx, target)
			if err != nil {
				return nil, err
			}
			transport, relay := net.Pipe()
			go func() { _ = mux.Relay(stream, relay) }()
			return transport, nil
		},
	}
	return proxy
}

func (proxy *httpProxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if proxy.config.Password != "" && !proxy.authorized(r.Header.Get("Proxy-Authorization")) {
		w.Header().Set("Proxy-Authenticate", `Basic realm="MultiTunnel"`)
		http.Error(w, "Proxy authentication required", http.StatusProxyAuthRequired)
		return
	}
	select {
	case proxy.slots <- struct{}{}:
		defer func() { <-proxy.slots }()
	default:
		http.Error(w, "Proxy connection limit reached", http.StatusServiceUnavailable)
		return
	}
	if r.Method == http.MethodConnect {
		proxy.connect(w, r)
		return
	}
	if r.URL.Scheme != "http" || r.URL.Host == "" || r.URL.User != nil {
		http.Error(w, "Expected an absolute http:// URL or CONNECT", http.StatusBadRequest)
		return
	}
	proxy.forward(w, r)
}

func (proxy *httpProxy) authorized(header string) bool {
	scheme, value, ok := strings.Cut(header, " ")
	if !ok || !strings.EqualFold(scheme, "basic") {
		return false
	}
	decoded, err := base64.StdEncoding.DecodeString(strings.TrimSpace(value))
	if err != nil {
		return false
	}
	login, password, ok := strings.Cut(string(decoded), ":")
	return ok && credentialsMatch(login, password, proxy.config)
}

func (proxy *httpProxy) openTimed(ctx context.Context, target string) (*mux.Stream, error) {
	if _, _, err := tunnel.SplitAddress(target); err != nil {
		return nil, &mux.OpenError{Status: mux.OpenBadAddress}
	}
	deadline, cancel := context.WithTimeout(ctx, localOpenTimeout)
	defer cancel()
	return proxy.open(deadline, target)
}

func (proxy *httpProxy) connect(w http.ResponseWriter, r *http.Request) {
	hijacker, ok := w.(http.Hijacker)
	if !ok {
		http.Error(w, "CONNECT requires HTTP/1.x", http.StatusHTTPVersionNotSupported)
		return
	}
	stream, err := proxy.openTimed(r.Context(), r.Host)
	if err != nil {
		writeProxyError(w, err)
		return
	}
	conn, rw, err := hijacker.Hijack()
	if err != nil {
		_ = stream.Close()
		return
	}
	defer conn.Close()
	stop := context.AfterFunc(proxy.ctx, func() { _ = conn.Close() })
	defer stop()
	_ = conn.SetDeadline(time.Now().Add(localHandshakeTimeout))
	if _, err := rw.WriteString("HTTP/1.1 200 Connection Established\r\n\r\n"); err != nil {
		_ = stream.Close()
		return
	}
	if err := rw.Flush(); err != nil {
		_ = stream.Close()
		return
	}
	_ = conn.SetDeadline(time.Time{})
	_ = mux.Relay(stream, &socketReader{Conn: conn, reader: rw.Reader})
}

func (proxy *httpProxy) forward(w http.ResponseWriter, r *http.Request) {
	// RoundTrip can still be forwarding the upload when the response arrives.
	_ = http.NewResponseController(w).EnableFullDuplex()
	req := r.Clone(r.Context())
	req.RequestURI = ""
	req.Host = req.URL.Host
	req.Close = false
	removeHopHeaders(req.Header)
	resp, err := proxy.transport.RoundTrip(req)
	if err != nil {
		writeProxyError(w, err)
		return
	}
	defer resp.Body.Close()
	removeHopHeaders(resp.Header)
	for name, values := range resp.Header {
		w.Header()[name] = values
	}
	w.WriteHeader(resp.StatusCode)
	_, _ = io.Copy(w, resp.Body)
}

func removeHopHeaders(header http.Header) {
	for _, value := range header.Values("Connection") {
		for _, name := range strings.Split(value, ",") {
			header.Del(strings.TrimSpace(name))
		}
	}
	for _, name := range []string{"Connection", "Proxy-Connection", "Keep-Alive", "Proxy-Authenticate", "Proxy-Authorization", "TE", "Trailer", "Transfer-Encoding", "Upgrade"} {
		header.Del(name)
	}
}

func writeProxyError(w http.ResponseWriter, err error) {
	status := http.StatusBadGateway
	switch streamStatus(err) {
	case mux.OpenBadAddress:
		status = http.StatusBadRequest
	case mux.OpenForbidden:
		status = http.StatusForbidden
	case mux.OpenTimeout:
		status = http.StatusGatewayTimeout
	}
	http.Error(w, http.StatusText(status), status)
}

type socketReader struct {
	net.Conn
	reader *bufio.Reader
}

func (conn *socketReader) Read(p []byte) (int, error) { return conn.reader.Read(p) }

func (conn *socketReader) CloseWrite() error {
	if half, ok := conn.Conn.(interface{ CloseWrite() error }); ok {
		return half.CloseWrite()
	}
	return conn.Close()
}
