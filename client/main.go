package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"log/slog"
	"net/netip"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"

	"org.agty.multitunnel/internal/diagnostics"
	"org.agty.multitunnel/internal/frontend"
	"org.agty.multitunnel/internal/logging"
	"org.agty.multitunnel/internal/protocol"
	"org.agty.multitunnel/internal/tunnel"
)

type config struct {
	ServerAddress  string          `json:"server_address"`
	SOCKSHTTPProxy frontend.Config `json:"socks_http_proxy"`
	Tunnels        []tunnelConfig  `json:"tunnels"`
	DirectTunnels  int             `json:"direct_tunnels"`
	Token          string          `json:"token"`
	Logging        logging.Config  `json:"logging"`
	Diagnostics    struct {
		Socket string `json:"socket"`
	} `json:"diagnostics"`
	TLS struct {
		CAFile     string `json:"ca_file"`
		ServerName string `json:"server_name"`
	} `json:"tls"`
}

type tunnelConfig struct {
	Type     proxyType `json:"type"`
	Address  string    `json:"address"`
	Port     uint16    `json:"port"`
	Login    string    `json:"login"`
	Password string    `json:"password"`
}

func main() {
	path := flag.String("config", "config.json", "path to the client JSON configuration")
	checkOnly := flag.Bool("check-config", false, "validate configuration and exit")
	flag.Parse()

	cfg, err := loadConfig(*path)
	if err != nil {
		log.Fatalf("client: configuration %q: %v", *path, err)
	}
	base := filepath.Dir(*path)
	settings, err := cfg.Logging.Resolve(base, "client")
	if err != nil {
		log.Fatalf("client: configuration %q: %v", *path, err)
	}
	fmt.Printf("client: configuration %q loaded (%d tunnels configured)\n", *path, cfg.tunnelCount())
	if *checkOnly {
		return
	}
	os.Exit(logging.Run(settings, func() error { return runConfiguredClient(cfg, base, settings.Path) }))
}

func runConfiguredClient(cfg config, base, logPath string) error {
	if len(cfg.Token) == 0 {
		return fmt.Errorf("token is required to start tunnels")
	}
	tlsConfig, err := cfg.tlsConfig(base)
	if err != nil {
		return fmt.Errorf("configure TLS: %w", err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	state := newClientState(cfg)
	path := diagnostics.SocketPath(cfg.Diagnostics.Socket, base)
	api, err := diagnostics.ListenLocal(ctx, path, diagnostics.LocalAPI{
		Client: diagnostics.Provider{State: state.snapshot, Log: logPath}, Server: state.session.OpenDiagnostics, Ping: state.session.Probe,
		Speed: diagnostics.NewSpeedTest(state.session.OpenSpeedTest),
	})
	if err != nil {
		slog.Warn("local diagnostics unavailable", "error", err)
	} else {
		defer api.Close()
		slog.Info("local diagnostics listening", "socket", path)
	}
	listeners, err := frontend.Listen(cfg.SOCKSHTTPProxy)
	if err != nil {
		return err
	}
	return runClient(ctx, cfg, tlsConfig, configuredDialer{}, state, listeners)
}

func loadConfig(path string) (config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return config{}, err
	}
	var cfg config
	wire := struct {
		*config
		DirectTunnels json.RawMessage `json:"direct_tunnels"`
	}{config: &cfg}
	if err := json.Unmarshal(data, &wire); err != nil {
		return config{}, err
	}
	if cfg.Tunnels == nil && wire.DirectTunnels != nil {
		if err := json.Unmarshal(wire.DirectTunnels, &cfg.DirectTunnels); err != nil {
			return config{}, fmt.Errorf("direct_tunnels: %w", err)
		}
	}
	if err := cfg.validate(); err != nil {
		return config{}, err
	}
	return cfg, nil
}

func (cfg config) validate() error {
	if _, _, err := tunnel.SplitAddress(cfg.ServerAddress); err != nil {
		return fmt.Errorf("server_address: %w", err)
	}
	if len(cfg.Token) > protocol.MaxHelloTokenSize {
		return fmt.Errorf("token must contain at most %d bytes", protocol.MaxHelloTokenSize)
	}
	proxy := cfg.SOCKSHTTPProxy
	if !validAddress(proxy.Address) {
		return fmt.Errorf("socks_http_proxy.address must be a hostname or IP address without a port")
	}
	if proxy.SOCKS5Port == 0 || proxy.HTTPPort == 0 || proxy.SOCKS5Port == proxy.HTTPPort {
		return fmt.Errorf("socks_http_proxy.socks5_port and http_port must be distinct ports in 1–65535")
	}
	if proxy.Password != "" && proxy.Login == "" {
		return fmt.Errorf("socks_http_proxy.login is required when password is set")
	}
	if proxy.Password != "" && (len(proxy.Login) > 255 || len(proxy.Password) > 255 || strings.Contains(proxy.Login, ":")) {
		return fmt.Errorf("socks_http_proxy credentials must fit SOCKS5 and HTTP Basic authentication")
	}
	if cfg.Tunnels == nil {
		if cfg.DirectTunnels <= 0 {
			return fmt.Errorf("direct_tunnels must be a positive integer when tunnels is null or omitted")
		}
		return nil
	}
	if len(cfg.Tunnels) == 0 {
		return fmt.Errorf("tunnels must contain at least one proxy")
	}
	for i, tunnel := range cfg.Tunnels {
		if tunnel.Type != proxySOCKS5 && tunnel.Type != proxyHTTP {
			return fmt.Errorf("tunnels[%d].type must be socks5 or http", i)
		}
		if !validAddress(tunnel.Address) {
			return fmt.Errorf("tunnels[%d].address must be a hostname or IP address without a port", i)
		}
		if tunnel.Port == 0 {
			return fmt.Errorf("tunnels[%d].port must be in 1–65535", i)
		}
		if tunnel.Password != "" && tunnel.Login == "" {
			return fmt.Errorf("tunnels[%d].login is required when password is set", i)
		}
		if tunnel.Type == proxySOCKS5 && tunnel.Password != "" && (len(tunnel.Login) > 255 || len(tunnel.Password) > 255) {
			return fmt.Errorf("tunnels[%d].SOCKS5 credentials must each contain at most 255 bytes", i)
		}
		if tunnel.Type == proxyHTTP && tunnel.Password != "" && strings.Contains(tunnel.Login, ":") {
			return fmt.Errorf("tunnels[%d].HTTP Basic username cannot contain a colon", i)
		}
	}
	return nil
}

func (cfg config) tlsConfig(base string) (*tls.Config, error) {
	serverName := cfg.TLS.ServerName
	if serverName == "" {
		var err error
		serverName, _, err = tunnel.SplitAddress(cfg.ServerAddress)
		if err != nil {
			return nil, err
		}
	}
	config := &tls.Config{MinVersion: tls.VersionTLS12, ServerName: serverName}
	if path := cfg.TLS.CAFile; path != "" {
		if !filepath.IsAbs(path) {
			path = filepath.Join(base, path)
		}
		pem, err := os.ReadFile(path)
		if err != nil {
			return nil, err
		}
		config.RootCAs = x509.NewCertPool()
		if !config.RootCAs.AppendCertsFromPEM(pem) {
			return nil, fmt.Errorf("CA file contains no valid certificates")
		}
	}
	return config, nil
}

func validAddress(address string) bool {
	if address == "" || strings.ContainsAny(address, " \t\r\n/[]") {
		return false
	}
	if strings.Contains(address, ":") {
		_, err := netip.ParseAddr(address)
		return err == nil
	}
	return true
}
