package mux

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"net"
	"slices"
	"sync"
	"time"

	"org.agty.multitunnel/internal/protocol"
)

var ErrNoActiveTunnels = errors.New("no active tunnels")

type PingStats struct {
	Tunnel     string   `json:"tunnel"`
	Sent       int      `json:"sent"`
	Replies    int      `json:"replies"`
	NoReplyPct float64  `json:"no_reply_percent"`
	MinimumMS  *float64 `json:"minimum_ms,omitempty"`
	MedianMS   *float64 `json:"median_ms,omitempty"`
	MaximumMS  *float64 `json:"maximum_ms,omitempty"`
	JitterMS   *float64 `json:"jitter_ms,omitempty"`
}

func (l *link) receivedPong(payload []byte) {
	id := binary.BigEndian.Uint64(payload)
	l.pingMu.Lock()
	defer l.pingMu.Unlock()
	if wait := l.pings[id]; wait != nil {
		select {
		case wait <- time.Now():
		default:
		}
	}
}

func (s *Session) ping(ctx context.Context, l *link, responseTimeout time.Duration) (time.Duration, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	l.pingMu.Lock()
	if l.pings == nil {
		l.pings = make(map[uint64]chan time.Time)
	}
	l.pingID++
	id := l.pingID
	wait := make(chan time.Time, 1)
	l.pings[id] = wait
	l.pingMu.Unlock()
	defer func() {
		l.pingMu.Lock()
		delete(l.pings, id)
		l.pingMu.Unlock()
	}()
	frame := protocol.Frame{Type: protocol.TypePing, SessionID: s.id, Payload: binary.BigEndian.AppendUint64(nil, id)}
	started, err := s.timedWriteOn(ctx, l, frame)
	if err != nil {
		return 0, fmt.Errorf("send tunnel PING: %w", err)
	}
	timeout := time.NewTimer(responseTimeout)
	defer timeout.Stop()
	select {
	case arrived := <-wait:
		return arrived.Sub(started), nil
	case <-timeout.C:
		return 0, errPongTimeout
	case <-ctx.Done():
		return 0, ctx.Err()
	case <-l.dead:
		return 0, net.ErrClosed
	}
}

func (s *Session) Probe(ctx context.Context) ([]PingStats, error) {
	s.mu.Lock()
	links := make([]*link, 0, len(s.links))
	for _, l := range s.links {
		select {
		case <-l.dead:
		default:
			links = append(links, l)
		}
	}
	s.mu.Unlock()
	if len(links) == 0 {
		return nil, ErrNoActiveTunnels
	}
	result := make([]PingStats, len(links))
	var workers sync.WaitGroup
	for i, l := range links {
		workers.Add(1)
		go func(i int, l *link) {
			defer workers.Done()
			const samples = 4
			var measurements []float64
			sent := 0
			for ; sent < samples && ctx.Err() == nil; sent++ {
				if elapsed, err := s.ping(ctx, l, 5*time.Second); err == nil {
					measurements = append(measurements, float64(elapsed)/float64(time.Millisecond))
				}
			}
			result[i] = summarizePing(l.id, sent, measurements)
		}(i, l)
	}
	workers.Wait()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return result, nil
}

func summarizePing(id string, sent int, measurements []float64) PingStats {
	result := PingStats{Tunnel: id, Sent: sent, Replies: len(measurements)}
	if sent != 0 {
		result.NoReplyPct = 100 * float64(sent-len(measurements)) / float64(sent)
	}
	if len(measurements) == 0 {
		return result
	}
	if len(measurements) > 1 {
		var jitter float64
		for i := 1; i < len(measurements); i++ {
			jitter += math.Abs(measurements[i] - measurements[i-1])
		}
		jitter /= float64(len(measurements) - 1)
		result.JitterMS = &jitter
	}
	slices.Sort(measurements)
	lowest, highest := measurements[0], measurements[len(measurements)-1]
	middle := len(measurements) / 2
	median := measurements[middle]
	if len(measurements)%2 == 0 {
		median = (median + measurements[middle-1]) / 2
	}
	result.MinimumMS, result.MedianMS, result.MaximumMS = &lowest, &median, &highest
	return result
}
