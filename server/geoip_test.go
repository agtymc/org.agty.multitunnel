package main

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"path/filepath"
	"testing"

	"google.golang.org/protobuf/encoding/protowire"
)

func geoFixture(code string, prefixes ...string) []byte {
	field := func(message []byte, number protowire.Number, payload []byte) []byte {
		return protowire.AppendBytes(protowire.AppendTag(message, number, protowire.BytesType), payload)
	}
	entry := field(nil, 1, []byte(code))
	for _, value := range prefixes {
		prefix := netip.MustParsePrefix(value)
		cidr := field(nil, 1, prefix.Addr().AsSlice())
		cidr = protowire.AppendVarint(protowire.AppendTag(cidr, 2, protowire.VarintType), uint64(prefix.Bits()))
		entry = field(entry, 2, cidr)
	}
	return field(nil, 1, entry)
}

func TestGeoIPRequiresConfiguredCountries(t *testing.T) {
	path := filepath.Join(t.TempDir(), "countries.dat")
	files := []geoFile{{Path: path}}
	cfg := outboundConfig{ipRuleConfig: ipRuleConfig{Countries: []string{"CN"}}}
	if _, err := loadGeoFiles(files, nil); err == nil {
		t.Fatal("missing GeoIP data accepted")
	}
	for _, invalid := range [][]byte{geoFixture("US", "203.0.113.0/24"), []byte("not protobuf"), geoFixture("CN")} {
		if err := os.WriteFile(path, invalid, 0o600); err != nil {
			t.Fatal(err)
		}
		catalog, err := loadGeoFiles(files, nil)
		if err == nil {
			_, err = newDestinationPolicy(cfg, catalog)
		}
		if err == nil {
			t.Fatal("invalid GeoIP data accepted")
		}
	}
}

func TestNullGeoFiles(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.json")
	if err := os.WriteFile(path, []byte(`{"listen_address":":9000","geo_files":null}`), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := loadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	files, err := resolveGeoFiles(dir, cfg.GeoFiles)
	if err != nil || len(files) != 0 {
		t.Fatalf("null geo_files: %v, %v", files, err)
	}
	if err := updateGeoFiles(context.Background(), files, nil, nil, io.Discard); err != nil {
		t.Fatalf("null geo_files must skip the update: %v", err)
	}
}

func TestGeoUpdateValidatesBeforeReplacingFiles(t *testing.T) {
	cnOld := geoFixture("CN", "198.51.100.0/24")
	cnNew := geoFixture("CN", "2001:db8:1::/48")
	us := geoFixture("US", "192.0.2.0/24")
	upstream := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/cn":
			_, _ = w.Write(cnNew)
		case "/us":
			_, _ = w.Write(us)
		default:
			_, _ = io.WriteString(w, "<html>error</html>")
		}
	}))
	defer upstream.Close()
	dir := t.TempDir()
	configured := []geoFile{
		{Path: "cn.dat", URL: upstream.URL + "/cn"},
		{Path: "extra/us.dat", URL: upstream.URL + "/bad"},
	}
	path := filepath.Join(dir, "cn.dat")
	if err := os.WriteFile(path, cnOld, 0o600); err != nil {
		t.Fatal(err)
	}
	update := func(countries ...string) error {
		files, err := resolveGeoFiles(dir, configured)
		if err != nil {
			t.Fatal(err)
		}
		return updateGeoFiles(context.Background(), files, countries, upstream.Client(), io.Discard)
	}
	if err := update("CN"); err == nil {
		t.Fatal("invalid download accepted")
	}
	configured[1].URL = upstream.URL + "/us"
	if err := update("CZ"); err == nil {
		t.Fatal("download missing a required country accepted")
	}
	if data, err := os.ReadFile(path); err != nil || !bytes.Equal(data, cnOld) {
		t.Fatalf("previous catalog changed after a failed update: %v", err)
	}
	if err := update("CN", "US"); err != nil {
		t.Fatal(err)
	}
	for path, want := range map[string][]byte{"cn.dat": cnNew, "extra/us.dat": us} {
		if data, err := os.ReadFile(filepath.Join(dir, path)); err != nil || !bytes.Equal(data, want) {
			t.Fatalf("wrong installed catalog %s: %v", path, err)
		}
	}
}
