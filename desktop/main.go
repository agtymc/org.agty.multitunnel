package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"time"

	"fyne.io/fyne/v2"
	"fyne.io/fyne/v2/app"

	"org.agty.multitunnel/internal/diagnostics"
)

type config struct {
	Diagnostics struct {
		Socket string `json:"socket"`
	} `json:"diagnostics"`
	RefreshSeconds int `json:"refresh_seconds"`
}

func main() {
	path := flag.String("config", "config.json", "path to the desktop JSON configuration")
	check := flag.Bool("check-config", false, "validate configuration and exit")
	flag.Parse()

	cfg, err := loadConfig(*path)
	if err != nil {
		log.Fatalf("desktop: configuration %q: %v", *path, err)
	}
	if *check {
		fmt.Printf("desktop: configuration %q valid\n", *path)
		return
	}

	application := app.NewWithID("org.agty.multitunnel.desktop")
	window := application.NewWindow("MultiTunnel")
	client := diagnosticsClient{http: diagnostics.LocalHTTPClient(cfg.Diagnostics.Socket)}
	defer client.http.CloseIdleConnections()
	ui := newDesktop(client, time.Duration(cfg.RefreshSeconds)*time.Second, fyne.Do)
	window.SetContent(ui.content())
	window.Resize(fyne.NewSize(960, 680))
	window.SetOnClosed(ui.close)
	window.Show()
	ui.start()
	application.Run()
}

func loadConfig(path string) (config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return config{}, err
	}
	cfg := &config{RefreshSeconds: 5}
	if err := json.Unmarshal(data, &cfg); err != nil {
		return config{}, err
	}
	if cfg == nil {
		return config{}, fmt.Errorf("expected a JSON object")
	}
	if cfg.RefreshSeconds < 2 || cfg.RefreshSeconds > 60 {
		return config{}, fmt.Errorf("refresh_seconds must be between 2 and 60")
	}
	base, err := filepath.Abs(filepath.Dir(path))
	if err != nil {
		return config{}, err
	}
	cfg.Diagnostics.Socket = diagnostics.SocketPath(cfg.Diagnostics.Socket, base)
	return *cfg, nil
}
