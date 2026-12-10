// Package diagnostics defines and serves MultiTunnel's operational diagnostics.
package diagnostics

import (
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

type Interface struct {
	Name     string   `json:"name"`
	RxBytes  uint64   `json:"rx_bytes"`
	TxBytes  uint64   `json:"tx_bytes"`
	RxPerSec *float64 `json:"rx_bytes_per_second,omitempty"`
	TxPerSec *float64 `json:"tx_bytes_per_second,omitempty"`
}

type System struct {
	Host                 string      `json:"host"`
	OS                   string      `json:"os"`
	Kernel               string      `json:"kernel,omitempty"`
	CPUs                 int         `json:"logical_cpus"`
	At                   time.Time   `json:"at"`
	UptimeSeconds        uint64      `json:"uptime_seconds"`
	ProcessUptimeSeconds uint64      `json:"process_uptime_seconds"`
	CPUPercent           *float64    `json:"cpu_percent,omitempty"`
	ProcessCPUPercent    *float64    `json:"process_cpu_percent,omitempty"`
	MemoryTotal          uint64      `json:"memory_total_bytes"`
	MemoryAvailable      uint64      `json:"memory_available_bytes"`
	ProcessRSS           uint64      `json:"process_rss_bytes"`
	Interfaces           []Interface `json:"interfaces"`
}

type Sampler struct {
	mu      sync.Mutex
	root    string
	started time.Time
	host    string
	last    System
	prev    counters
}

type counters struct {
	cpuTotal, cpuIdle, process uint64
	network                    map[string]Interface
}

func NewSampler() *Sampler {
	host, _ := os.Hostname()
	return &Sampler{root: "/proc", host: host, started: time.Now()}
}

// Sample caches procfs reads for one second, including across simultaneous requests.
func (s *Sampler) Sample() System {
	return s.sampleAt(time.Now())
}

func (s *Sampler) sampleAt(now time.Time) System {
	s.mu.Lock()
	defer s.mu.Unlock()
	if now.Sub(s.last.At) < time.Second {
		return s.last
	}
	result := System{Host: s.host, OS: runtime.GOOS, CPUs: runtime.NumCPU(), At: now.UTC(), ProcessUptimeSeconds: uint64(now.Sub(s.started).Seconds()), Interfaces: []Interface{}}
	result.Kernel = strings.TrimSpace(s.read("sys/kernel/osrelease"))
	if fields := strings.Fields(s.read("uptime")); len(fields) > 0 {
		uptime, _ := strconv.ParseFloat(fields[0], 64)
		if uptime > 0 {
			result.UptimeSeconds = uint64(uptime)
		}
	}
	memory := memoryFields(s.read("meminfo"))
	result.MemoryTotal, result.MemoryAvailable = memory["MemTotal"], memory["MemAvailable"]
	result.ProcessRSS = memoryFields(s.read("self/status"))["VmRSS"]
	total, idle := cpuFields(s.read("stat"))
	current := counters{cpuTotal: total, cpuIdle: idle, process: processTicks(s.read("self/stat")), network: networkFields(s.read("net/dev"))}
	if !s.last.At.IsZero() && current.cpuTotal > s.prev.cpuTotal && s.prev.cpuTotal > 0 {
		delta := current.cpuTotal - s.prev.cpuTotal
		if current.cpuIdle >= s.prev.cpuIdle && current.cpuIdle-s.prev.cpuIdle <= delta {
			percent := 100 * float64(delta-(current.cpuIdle-s.prev.cpuIdle)) / float64(delta)
			result.CPUPercent = &percent
		}
		if current.process >= s.prev.process {
			percent := 100 * float64(current.process-s.prev.process) / float64(delta)
			result.ProcessCPUPercent = &percent
		}
	}
	for name, iface := range current.network {
		if previous, exists := s.prev.network[name]; exists {
			seconds := now.Sub(s.last.At).Seconds()
			iface.RxPerSec = counterRate(previous.RxBytes, iface.RxBytes, seconds)
			iface.TxPerSec = counterRate(previous.TxBytes, iface.TxBytes, seconds)
		}
		result.Interfaces = append(result.Interfaces, iface)
	}
	slices.SortFunc(result.Interfaces, func(a, b Interface) int { return strings.Compare(a.Name, b.Name) })
	s.last, s.prev = result, current
	return result
}

func (s *Sampler) read(name string) string {
	data, _ := os.ReadFile(filepath.Join(s.root, name))
	return string(data)
}

func count(value string) uint64 {
	n, _ := strconv.ParseUint(value, 10, 64)
	return n
}

func cpuFields(data string) (uint64, uint64) {
	line, _, _ := strings.Cut(data, "\n")
	fields := strings.Fields(line)
	if len(fields) < 5 || fields[0] != "cpu" {
		return 0, 0
	}
	var total uint64
	for _, value := range fields[1:min(9, len(fields))] {
		total += count(value)
	}
	idle := count(fields[4])
	if len(fields) > 5 {
		idle += count(fields[5])
	}
	return total, idle
}

func processTicks(data string) uint64 {
	end := strings.LastIndexByte(data, ')')
	if end < 0 {
		return 0
	}
	fields := strings.Fields(data[end+1:])
	if len(fields) < 13 {
		return 0
	}
	return count(fields[11]) + count(fields[12])
}

func memoryFields(data string) map[string]uint64 {
	values := make(map[string]uint64)
	for _, line := range strings.Split(data, "\n") {
		name, value, ok := strings.Cut(line, ":")
		fields := strings.Fields(value)
		if ok && len(fields) == 2 && fields[1] == "kB" {
			values[name] = count(fields[0]) * 1024
		}
	}
	return values
}

func networkFields(data string) map[string]Interface {
	values := make(map[string]Interface)
	for _, line := range strings.Split(data, "\n") {
		name, counters, ok := strings.Cut(line, ":")
		fields := strings.Fields(counters)
		if ok && len(fields) >= 16 {
			name = strings.TrimSpace(name)
			values[name] = Interface{Name: name, RxBytes: count(fields[0]), TxBytes: count(fields[8])}
		}
	}
	return values
}

func counterRate(previous, current uint64, seconds float64) *float64 {
	if current < previous || seconds <= 0 {
		return nil
	}
	rate := float64(current-previous) / seconds
	return &rate
}
