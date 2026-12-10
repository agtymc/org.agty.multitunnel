package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
)

func main() {
	path := flag.String("config", "config.json", "path to the desktop JSON configuration")
	flag.Parse()

	if err := checkConfig(*path); err != nil {
		log.Fatalf("desktop: configuration %q: %v", *path, err)
	}
	fmt.Printf("desktop: configuration %q loaded\n", *path)
}

func checkConfig(path string) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	var cfg *struct{}
	if err := json.Unmarshal(data, &cfg); err != nil {
		return err
	}
	if cfg == nil {
		return fmt.Errorf("expected a JSON object")
	}
	return nil
}
