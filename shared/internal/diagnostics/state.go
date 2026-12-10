package diagnostics

import (
	"time"

	"org.agty.multitunnel/internal/mux"
)

type Snapshot struct {
	Side       string        `json:"side"`
	System     System        `json:"system"`
	Connection mux.Snapshot  `json:"connection"`
	Configured []TunnelState `json:"configured_tunnels,omitempty"`
	Egress     []EgressState `json:"egress,omitempty"`
}

type TunnelState struct {
	Index      int       `json:"index"`
	Type       string    `json:"type"`
	State      string    `json:"state"`
	Since      time.Time `json:"since"`
	Reconnects uint64    `json:"reconnects"`
}

type EgressState struct {
	ProxyID           string  `json:"proxy_id,omitempty"`
	Direct            bool    `json:"direct"`
	ActiveStreams     int     `json:"active_streams"`
	Connections       uint64  `json:"connections"`
	Errors            uint64  `json:"errors"`
	AuthErrors        uint64  `json:"auth_errors"`
	DestinationErrors uint64  `json:"destination_errors"`
	FallbackAttempts  uint64  `json:"fallback_attempts"`
	Bytes             int64   `json:"bytes"`
	BytesPerSecond    float64 `json:"bytes_per_second"`
	LastConnectMS     int64   `json:"last_connect_ms"`
}

type PingReport struct {
	At      time.Time       `json:"at"`
	Tunnels []mux.PingStats `json:"tunnels"`
}
