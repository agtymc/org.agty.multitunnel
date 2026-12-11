package main

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strings"
	"syscall"

	"org.agty.multitunnel/internal/logging"
	"org.agty.multitunnel/internal/protocol"
	"org.agty.multitunnel/internal/tunnel"
)

type config struct {
	ListenAddress string          `json:"listen_address"`
	Token         string          `json:"token"`
	Egress        egressConfig    `json:"egress"`
	Logging       logging.Config  `json:"logging"`
	GeoFiles      []geoFile       `json:"geo_files"`
	BlockOutbound *outboundConfig `json:"block-outbound"`
	BlockInbound  inboundConfig   `json:"block-inbound"`
	AllowInbound  inboundConfig   `json:"allow-inbound"`
	Diagnostics   struct {
		Enabled bool `json:"enabled"`
	} `json:"diagnostics"`
	TLS struct {
		CertFile string `json:"cert_file"`
		KeyFile  string `json:"key_file"`
	} `json:"tls"`
}

func main() {
	path := flag.String("config", "config.json", "path to the server JSON configuration")
	checkOnly := flag.Bool("check-config", false, "validate configuration and exit")
	generateToken := flag.Bool("generate-token", false, "print a new authentication token and exit")
	updateGeo := flag.Bool("update-geo", false, "download configured GeoIP files and exit")
	flag.Parse()

	if *updateGeo && (*generateToken || *checkOnly) {
		log.Fatal("server: -update-geo must be used on its own")
	}
	if *generateToken {
		var secret [32]byte
		if _, err := rand.Read(secret[:]); err != nil {
			log.Fatalf("server: generate token: %v", err)
		}
		fmt.Println(hex.EncodeToString(secret[:]))
		return
	}

	cfg, err := loadConfig(*path)
	if err != nil {
		log.Fatalf("server: configuration %q: %v", *path, err)
	}
	base := filepath.Dir(*path)
	files, err := resolveGeoFiles(base, cfg.GeoFiles)
	if err != nil {
		log.Fatalf("server: configuration %q: %v", *path, err)
	}
	countries := slices.Concat(cfg.BlockOutbound.Countries, cfg.BlockInbound.Countries, cfg.AllowInbound.Countries)
	if *updateGeo {
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()
		if err := updateGeoFiles(ctx, files, countries, geoDownloadClient(), os.Stdout); err != nil {
			log.Fatalf("server: %v", err)
		}
		return
	}
	egress, err := newEgressPool(cfg.Egress)
	if err != nil {
		log.Fatalf("server: configuration %q: %v", *path, err)
	}
	var catalog geoCatalog
	if len(countries) > 0 {
		catalog, err = loadGeoFiles(files, nil)
		if err != nil {
			log.Fatalf("server: configuration %q: %v", *path, err)
		}
	}
	egress.policy, err = newDestinationPolicy(*cfg.BlockOutbound, catalog)
	if err != nil {
		log.Fatalf("server: configuration %q: %v", *path, err)
	}
	inbound, err := newInboundPolicy(cfg.BlockInbound, cfg.AllowInbound, catalog)
	if err != nil {
		log.Fatalf("server: configuration %q: %v", *path, err)
	}
	settings, err := cfg.Logging.Resolve(base, "server")
	if err != nil {
		log.Fatalf("server: configuration %q: %v", *path, err)
	}
	if *checkOnly {
		fmt.Printf("server: configuration %q loaded\n", *path)
		return
	}
	os.Exit(logging.Run(settings, func() error { return runConfiguredServer(cfg, base, egress, inbound, settings.Path) }))
}

func runConfiguredServer(cfg config, base string, egress *egressPool, inbound inboundPolicy, logPath string) error {
	if cfg.Token == "" || cfg.TLS.CertFile == "" || cfg.TLS.KeyFile == "" {
		return fmt.Errorf("token, tls.cert_file and tls.key_file are required to start the listener")
	}
	certificate, err := tls.LoadX509KeyPair(configPath(base, cfg.TLS.CertFile), configPath(base, cfg.TLS.KeyFile))
	if err != nil {
		return fmt.Errorf("configure TLS: %w", err)
	}
	listener, err := net.Listen("tcp", cfg.ListenAddress)
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	slog.Info("server listening", "address", listener.Addr(), "egress_mode", egress.mode, "selection", egress.selection,
		"proxies", len(egress.proxies), "direct_fallback", egress.directFallback)
	go egress.report(ctx)
	tlsConfig := &tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{certificate}}
	sessions := newSessionRegistry(cfg.Token, egress.openStream)
	if cfg.Diagnostics.Enabled {
		sessions.service = newServerDiagnostics(egress, logPath)
		slog.Info("in-session server diagnostics enabled")
	}
	defer sessions.Close()
	return serve(ctx, listener, tlsConfig, sessions, inbound)
}

func loadConfig(path string) (config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return config{}, err
	}
	var cfg config
	wire := struct {
		*config
		Outbound json.RawMessage `json:"block-outbound"`
		Legacy   json.RawMessage `json:"blocking"`
	}{config: &cfg}
	if err := json.Unmarshal(data, &wire); err != nil {
		return config{}, err
	}
	outbound := wire.Outbound
	if outbound == nil {
		outbound = wire.Legacy
	}
	if outbound != nil {
		if err := json.Unmarshal(outbound, &cfg.BlockOutbound); err != nil {
			return config{}, fmt.Errorf("block-outbound: %w", err)
		}
	}
	if wire.Outbound != nil && cfg.BlockOutbound != nil && wire.Legacy != nil && string(wire.Legacy) != "null" {
		return config{}, fmt.Errorf("configure only block-outbound or its legacy name blocking")
	}
	if cfg.BlockOutbound == nil {
		cfg.BlockOutbound = &outboundConfig{}
	}
	address := cfg.ListenAddress
	if strings.HasPrefix(address, ":") {
		address = "0.0.0.0" + address
	}
	if _, _, err := tunnel.SplitAddress(address); err != nil {
		return config{}, fmt.Errorf("listen_address: %w", err)
	}
	if len(cfg.Token) > protocol.MaxHelloTokenSize {
		return config{}, fmt.Errorf("token must contain at most %d bytes", protocol.MaxHelloTokenSize)
	}
	return cfg, nil
}

func configPath(base, path string) string {
	if filepath.IsAbs(path) {
		return path
	}
	return filepath.Join(base, path)
}
