package main

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"sync"
	"time"

	"org.agty.multitunnel/internal/mux"
	"org.agty.multitunnel/internal/protocol"
)

// sessionRegistrar authenticates the token and creates a session for a zero ID
// or resolves the requested active session owned by the authenticated client.
type sessionRegistrar interface {
	// Register returns the session ID on success or a protocol refusal with a
	// zero ID. An internal error aborts registration and takes precedence.
	Register(ctx context.Context, requested protocol.SessionID, token []byte) (protocol.SessionID, protocol.HelloStatus, error)
	Release(session protocol.SessionID)
	Streams(ctx context.Context, session protocol.SessionID) *mux.Session
}

type sessionRegistry struct {
	tokenHash [sha256.Size]byte
	mu        sync.Mutex
	active    map[protocol.SessionID]int
	engines   map[protocol.SessionID]*mux.Session
	idle      map[protocol.SessionID]*idleSession
	retention time.Duration
	open      mux.Opener
	service   func(func() mux.Snapshot) mux.Opener
}

type idleSession struct {
	deadline time.Time
	timer    *time.Timer
}

func newSessionRegistry(token string, open mux.Opener) *sessionRegistry {
	return &sessionRegistry{
		tokenHash: sha256.Sum256([]byte(token)), active: make(map[protocol.SessionID]int),
		engines: make(map[protocol.SessionID]*mux.Session), idle: make(map[protocol.SessionID]*idleSession),
		retention: mux.RecoveryTimeout, open: open,
	}
}

func (registry *sessionRegistry) Register(ctx context.Context, requested protocol.SessionID, token []byte) (protocol.SessionID, protocol.HelloStatus, error) {
	var zero protocol.SessionID
	hash := sha256.Sum256(token)
	if subtle.ConstantTimeCompare(hash[:], registry.tokenHash[:]) != 1 {
		return zero, protocol.HelloAuthFailed, nil
	}
	registry.mu.Lock()
	defer registry.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return zero, protocol.HelloUnavailable, err
	}
	if requested != zero {
		if registry.active[requested] == 0 {
			idle := registry.idle[requested]
			if idle == nil {
				return zero, protocol.HelloUnavailable, nil
			}
			if !time.Now().Before(idle.deadline) {
				registry.expireLocked(requested)
				return zero, protocol.HelloUnavailable, nil
			}
			idle.timer.Stop()
			delete(registry.idle, requested)
		}
		registry.active[requested]++
		return requested, protocol.HelloSuccess, nil
	}
	for {
		var id protocol.SessionID
		if _, err := rand.Read(id[:]); err != nil {
			return zero, protocol.HelloUnavailable, err
		}
		if id != zero && registry.active[id] == 0 && registry.idle[id] == nil {
			registry.active[id] = 1
			return id, protocol.HelloSuccess, nil
		}
	}
}

func (registry *sessionRegistry) Release(id protocol.SessionID) {
	registry.mu.Lock()
	defer registry.mu.Unlock()
	switch registry.active[id] {
	case 0:
		return
	case 1:
		delete(registry.active, id)
		idle := &idleSession{deadline: time.Now().Add(registry.retention)}
		registry.idle[id] = idle
		idle.timer = time.AfterFunc(registry.retention, func() {
			registry.mu.Lock()
			defer registry.mu.Unlock()
			if registry.idle[id] == idle {
				registry.expireLocked(id)
			}
		})
	default:
		registry.active[id]--
	}
}

func (registry *sessionRegistry) expireLocked(id protocol.SessionID) {
	if idle := registry.idle[id]; idle != nil {
		idle.timer.Stop()
		delete(registry.idle, id)
	}
	if engine := registry.engines[id]; engine != nil {
		engine.Close()
		delete(registry.engines, id)
	}
}

func (registry *sessionRegistry) Close() {
	registry.mu.Lock()
	defer registry.mu.Unlock()
	for id := range registry.idle {
		registry.expireLocked(id)
	}
	for id := range registry.engines {
		registry.expireLocked(id)
	}
	clear(registry.active)
}

func (registry *sessionRegistry) Streams(ctx context.Context, id protocol.SessionID) *mux.Session {
	registry.mu.Lock()
	defer registry.mu.Unlock()
	engine := registry.engines[id]
	if engine == nil {
		var openDiagnostics mux.Opener
		if registry.service != nil {
			openDiagnostics = registry.service(func() mux.Snapshot { return engine.Snapshot() })
		}
		engine = mux.NewSessionWithDiagnostics(ctx, id, registry.open, openDiagnostics)
		registry.engines[id] = engine
	}
	return engine
}
