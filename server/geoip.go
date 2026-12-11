package main

import (
	"fmt"
	"io"
	"net/netip"
	"os"
	"strings"

	"google.golang.org/protobuf/encoding/protowire"
)

const maxGeoFileBytes = 64 << 20

type geoEntry struct {
	prefixes []netip.Prefix
	inverse  bool
}

type geoCatalog map[string]geoEntry

func readGeoFile(reader io.Reader) (geoCatalog, error) {
	raw, err := io.ReadAll(io.LimitReader(reader, maxGeoFileBytes+1))
	if err != nil {
		return nil, err
	}
	if len(raw) > maxGeoFileBytes {
		return nil, fmt.Errorf("GeoIP file is larger than %d MiB", maxGeoFileBytes>>20)
	}
	catalog := make(geoCatalog)
	// V2Ray/Xray GeoIPList contains repeated GeoIP entries in field 1.
	if err := readGeoFields(raw, func(number protowire.Number, kind protowire.Type, data []byte) error {
		if number != 1 {
			return nil
		}
		if kind != protowire.BytesType {
			return fmt.Errorf("invalid GeoIPList entry")
		}
		entry, _ := protowire.ConsumeBytes(data)
		code, parsed, err := parseGeoEntry(entry)
		if err != nil {
			return err
		}
		return catalog.merge(code, parsed)
	}); err != nil {
		return nil, err
	}
	if len(catalog) == 0 {
		return nil, fmt.Errorf("GeoIP file contains no entries")
	}
	return catalog, nil
}

func (catalog geoCatalog) merge(code string, entry geoEntry) error {
	current, exists := catalog[code]
	if exists && current.inverse != entry.inverse {
		return fmt.Errorf("conflicting GeoIP entries for %q", code)
	}
	current.inverse = entry.inverse
	current.prefixes = append(current.prefixes, entry.prefixes...)
	catalog[code] = current
	return nil
}

func parseGeoEntry(raw []byte) (string, geoEntry, error) {
	var code string
	var entry geoEntry
	err := readGeoFields(raw, func(number protowire.Number, kind protowire.Type, data []byte) error {
		switch number {
		case 1:
			if kind != protowire.BytesType {
				return fmt.Errorf("invalid GeoIP country code")
			}
			value, _ := protowire.ConsumeString(data)
			code = strings.ToUpper(value)
		case 2:
			if kind != protowire.BytesType {
				return fmt.Errorf("invalid GeoIP CIDR entry")
			}
			value, _ := protowire.ConsumeBytes(data)
			prefix, err := parseGeoPrefix(value)
			if err != nil {
				return err
			}
			entry.prefixes = append(entry.prefixes, prefix)
		case 3:
			if kind != protowire.VarintType {
				return fmt.Errorf("invalid GeoIP inverse flag")
			}
			value, _ := protowire.ConsumeVarint(data)
			entry.inverse = value != 0
		}
		return nil
	})
	if err != nil {
		return "", geoEntry{}, err
	}
	if strings.TrimSpace(code) == "" || len(entry.prefixes) == 0 {
		return "", geoEntry{}, fmt.Errorf("GeoIP entry has no code or CIDRs")
	}
	return code, entry, nil
}

func parseGeoPrefix(raw []byte) (netip.Prefix, error) {
	var addr netip.Addr
	var bits uint64
	err := readGeoFields(raw, func(number protowire.Number, kind protowire.Type, data []byte) error {
		switch number {
		case 1:
			if kind != protowire.BytesType {
				return fmt.Errorf("invalid GeoIP CIDR address")
			}
			value, _ := protowire.ConsumeBytes(data)
			addr, _ = netip.AddrFromSlice(value)
		case 2:
			if kind != protowire.VarintType {
				return fmt.Errorf("invalid GeoIP CIDR size")
			}
			bits, _ = protowire.ConsumeVarint(data)
		}
		return nil
	})
	if err != nil {
		return netip.Prefix{}, err
	}
	if !addr.IsValid() || bits > uint64(addr.BitLen()) {
		return netip.Prefix{}, fmt.Errorf("invalid GeoIP CIDR")
	}
	return netip.PrefixFrom(addr, int(bits)).Masked(), nil
}

func readGeoFields(raw []byte, visit func(protowire.Number, protowire.Type, []byte) error) error {
	for len(raw) > 0 {
		number, kind, tagSize := protowire.ConsumeTag(raw)
		if tagSize < 0 {
			return protowire.ParseError(tagSize)
		}
		raw = raw[tagSize:]
		size := protowire.ConsumeFieldValue(number, kind, raw)
		if size < 0 {
			return protowire.ParseError(size)
		}
		if err := visit(number, kind, raw[:size]); err != nil {
			return err
		}
		raw = raw[size:]
	}
	return nil
}

func loadGeoFiles(files []geoFile, replacements map[string]string) (geoCatalog, error) {
	catalog := make(geoCatalog)
	for _, source := range files {
		path := source.Path
		if replacement, ok := replacements[path]; ok {
			path = replacement
		}
		file, err := os.Open(path)
		if err != nil {
			return nil, fmt.Errorf("GeoIP %q: %w", source.Path, err)
		}
		data, err := readGeoFile(file)
		_ = file.Close()
		if err != nil {
			return nil, fmt.Errorf("GeoIP %q: %w", source.Path, err)
		}
		for code, entry := range data {
			if err := catalog.merge(code, entry); err != nil {
				return nil, fmt.Errorf("GeoIP %q: %w", source.Path, err)
			}
		}
	}
	return catalog, nil
}

func addCountries(catalog geoCatalog, countries []string, add func(netip.Prefix)) error {
	for i, value := range countries {
		code := strings.ToUpper(strings.TrimSpace(value))
		if len(code) != 2 || code[0] < 'A' || code[0] > 'Z' || code[1] < 'A' || code[1] > 'Z' {
			return fmt.Errorf("countries[%d]: expected a two-letter country code", i)
		}
		entry, ok := catalog[code]
		if !ok {
			return fmt.Errorf("countries[%d]: country %s missing from geo_files", i, code)
		}
		if entry.inverse {
			return fmt.Errorf("countries[%d]: inverted GeoIP entry for %s", i, code)
		}
		for _, prefix := range entry.prefixes {
			add(prefix)
		}
	}
	return nil
}
