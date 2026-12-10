package diagnostics

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestSamplerUsesDeltasAndCaches(t *testing.T) {
	dir := t.TempDir()
	write := func(name, value string) {
		t.Helper()
		path := filepath.Join(dir, name)
		if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(value), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	proc := func(user, system string) string {
		return "42 (process space)) S " + strings.Repeat("0 ", 10) + user + " " + system + " 0"
	}
	write("uptime", "42.25 90.50\n")
	write("sys/kernel/osrelease", "test-kernel\n")
	write("meminfo", "MemTotal: 1024 kB\nMemAvailable: 512 kB\n")
	write("self/status", "VmRSS: 512 kB\n")
	write("self/stat", proc("2", "1"))
	write("stat", "cpu 20 0 15 65 0 0 0 0 0 0\n")
	write("net/dev", "eth0: 100 0 0 0 0 0 0 0 20 0 0 0 0 0 0 0\n")
	start := time.Now()
	sampler := &Sampler{root: dir, host: "test", started: start.Add(-2 * time.Second)}
	first := sampler.sampleAt(start)
	if first.CPUPercent != nil || len(first.Interfaces) != 1 || first.Interfaces[0].RxPerSec != nil || first.MemoryTotal != 1024*1024 || first.Kernel != "test-kernel" {
		t.Fatalf("initial sample: %+v", first)
	}
	write("self/stat", proc("4", "4"))
	write("stat", "cpu 30 0 30 140 0 0 0 0 0 0\n")
	write("net/dev", "eth0: 500 0 0 0 0 0 0 0 10 0 0 0 0 0 0 0\n")
	if cached := sampler.sampleAt(start.Add(time.Millisecond)); !cached.At.Equal(first.At) {
		t.Fatal("read procfs again before the cache expired")
	}
	second := sampler.sampleAt(start.Add(2 * time.Second))
	if second.CPUPercent == nil || *second.CPUPercent != 25 || second.ProcessCPUPercent == nil || *second.ProcessCPUPercent != 5 {
		t.Fatalf("CPU sample: %+v", second)
	}
	if second.Interfaces[0].RxPerSec == nil || *second.Interfaces[0].RxPerSec != 200 || second.Interfaces[0].TxPerSec != nil || second.UptimeSeconds != 42 || second.ProcessUptimeSeconds != 4 {
		t.Fatalf("network or uptime sample: %+v", second)
	}
}
