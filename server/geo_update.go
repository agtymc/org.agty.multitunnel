package main

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"
)

type geoFile struct {
	Path string `json:"path"`
	URL  string `json:"url"`
}

func resolveGeoFiles(base string, files []geoFile) ([]geoFile, error) {
	out := make([]geoFile, 0, len(files))
	seen := make(map[string]struct{}, len(files))
	for i, file := range files {
		if strings.TrimSpace(file.Path) == "" {
			return nil, fmt.Errorf("geo_files[%d].path is required", i)
		}
		file.Path = filepath.Clean(configPath(base, file.Path))
		if _, exists := seen[file.Path]; exists {
			return nil, fmt.Errorf("geo_files[%d].path must be unique", i)
		}
		seen[file.Path] = struct{}{}
		if file.URL != "" {
			source, err := url.Parse(file.URL)
			if err != nil || source.Scheme != "https" || source.Hostname() == "" || source.User != nil || source.Fragment != "" {
				return nil, fmt.Errorf("geo_files[%d].url must be an HTTPS URL", i)
			}
			if !strings.EqualFold(filepath.Ext(file.Path), ".dat") {
				return nil, fmt.Errorf("geo_files[%d].path must end in .dat for downloads", i)
			}
		}
		out = append(out, file)
	}
	return out, nil
}

func updateGeoFiles(ctx context.Context, files []geoFile, countries []string, client *http.Client, output io.Writer) error {
	if len(files) == 0 {
		fmt.Fprintln(output, "server: no GeoIP files configured")
		return nil
	}
	staged := make(map[string]string)
	defer func() {
		for _, path := range staged {
			_ = os.Remove(path)
		}
	}()
	for _, file := range files {
		if file.URL == "" {
			continue
		}
		path, err := stageGeoFile(ctx, client, file)
		if err != nil {
			return fmt.Errorf("update GeoIP %q: %w", file.Path, err)
		}
		staged[file.Path] = path
	}
	if len(staged) == 0 {
		return fmt.Errorf("no GeoIP downloads configured")
	}
	if len(countries) > 0 {
		catalog, err := loadGeoFiles(files, staged)
		if err != nil {
			return err
		}
		if err := addCountries(catalog, countries, func(netip.Prefix) {}); err != nil {
			return err
		}
	}
	for _, file := range files {
		if path, ok := staged[file.Path]; ok {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := os.Rename(path, file.Path); err != nil {
				return fmt.Errorf("install GeoIP %q: %w", file.Path, err)
			}
			fmt.Fprintf(output, "server: GeoIP updated %q\n", file.Path)
		}
	}
	return nil
}

func geoDownloadClient() *http.Client {
	return &http.Client{Timeout: 2 * time.Minute, CheckRedirect: func(req *http.Request, via []*http.Request) error {
		if req.URL.Scheme != "https" || len(via) >= 10 {
			return fmt.Errorf("invalid GeoIP download redirect")
		}
		return nil
	}}
}

func stageGeoFile(ctx context.Context, client *http.Client, file geoFile) (string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, file.URL, nil)
	if err != nil {
		return "", err
	}
	response, err := client.Do(req)
	if err != nil {
		return "", err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return "", fmt.Errorf("download returned HTTP %d", response.StatusCode)
	}
	if response.ContentLength > maxGeoFileBytes {
		return "", fmt.Errorf("GeoIP download exceeds size limit")
	}
	info, err := os.Lstat(file.Path)
	if err == nil && !info.Mode().IsRegular() {
		return "", fmt.Errorf("GeoIP destination must be a regular file")
	}
	if err != nil && !os.IsNotExist(err) {
		return "", err
	}
	dir := filepath.Dir(file.Path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", err
	}
	temp, err := os.CreateTemp(dir, ".geoip-*")
	if err != nil {
		return "", err
	}
	path := temp.Name()
	if err := writeGeoFile(temp, response.Body); err != nil {
		_ = os.Remove(path)
		return "", err
	}
	return path, nil
}

func writeGeoFile(file *os.File, source io.Reader) (err error) {
	defer func() {
		if closeErr := file.Close(); err == nil {
			err = closeErr
		}
	}()
	written, err := io.Copy(file, io.LimitReader(source, maxGeoFileBytes+1))
	if err != nil {
		return err
	}
	if written > maxGeoFileBytes {
		return fmt.Errorf("GeoIP download exceeds size limit")
	}
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		return err
	}
	if _, err := readGeoFile(file); err != nil {
		return fmt.Errorf("invalid GeoIP download: %w", err)
	}
	// The catalog is public data and may be updated by a different user
	// from the one running the server.
	if err := file.Chmod(0o644); err != nil {
		return err
	}
	return file.Sync()
}
