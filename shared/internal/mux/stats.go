package mux

import (
	"fmt"
	"time"
)

type Snapshot struct {
	Session       string      `json:"session,omitempty"`
	ActiveStreams int         `json:"active_streams"`
	Tunnels       []LinkState `json:"tunnels"`
}

type LinkState struct {
	ID                string    `json:"id"`
	ConnectedAt       time.Time `json:"connected_at"`
	RTTMilliseconds   float64   `json:"rtt_ms"`
	BytesPerSecond    float64   `json:"bytes_per_second"`
	InFlightBytes     int       `json:"in_flight_bytes"`
	SentDataBytes     uint64    `json:"sent_data_bytes"`
	ReceivedDataBytes uint64    `json:"received_data_bytes"`
}

func (s *Session) Snapshot() Snapshot {
	s.mu.Lock()
	defer s.mu.Unlock()
	result := Snapshot{Session: fmt.Sprintf("%x", s.id[:4]), ActiveStreams: len(s.streams), Tunnels: make([]LinkState, 0, len(s.links))}
	for _, l := range s.links {
		select {
		case <-l.dead:
			continue
		default:
		}
		result.Tunnels = append(result.Tunnels, LinkState{
			ID: l.id, ConnectedAt: l.connectedAt, RTTMilliseconds: float64(l.rtt) / float64(time.Millisecond),
			BytesPerSecond: l.rate, InFlightBytes: l.inFlight, SentDataBytes: l.sentBytes, ReceivedDataBytes: l.receivedBytes,
		})
	}
	return result
}
