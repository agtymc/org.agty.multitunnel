package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
)

type config struct {
	ListenAddress string `json:"listen_address"`
}

func main() {
	path := flag.String("config", "config.json", "path to the server JSON configuration")
	flag.Parse()

	if err := checkConfig(*path); err != nil {
		log.Fatalf("server: configuration %q: %v", *path, err)
	}
	fmt.Printf("server: configuration %q loaded\n", *path)
}

func checkConfig(path string) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	var cfg config
	if err := json.Unmarshal(data, &cfg); err != nil {
		return err
	}
	if cfg.ListenAddress == "" {
		return fmt.Errorf("listen_address is required")
	}
	return nil
}
