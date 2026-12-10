package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net/netip"
	"os"
	"strings"
)

type config struct {
	ServerAddress  string           `json:"server_address"`
	SOCKSHTTPProxy localProxyConfig `json:"socks_http_proxy"`
	Tunnels        []tunnelConfig   `json:"tunnels"`
}

type localProxyConfig struct {
	Address    string `json:"address"`
	SOCKS5Port uint16 `json:"socks5_port"`
	HTTPPort   uint16 `json:"http_port"`
	Login      string `json:"login"`
	Password   string `json:"password"`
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
	flag.Parse()

	cfg, err := loadConfig(*path)
	if err != nil {
		log.Fatalf("client: configuration %q: %v", *path, err)
	}
	fmt.Printf("client: configuration %q loaded (%d tunnels configured)\n", *path, len(cfg.Tunnels))
}

func loadConfig(path string) (config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return config{}, err
	}
	var cfg config
	if err := json.Unmarshal(data, &cfg); err != nil {
		return config{}, err
	}
	if err := cfg.validate(); err != nil {
		return config{}, err
	}
	return cfg, nil
}

func (cfg config) validate() error {
	if strings.TrimSpace(cfg.ServerAddress) == "" {
		return fmt.Errorf("server_address is required")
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
	}
	return nil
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
