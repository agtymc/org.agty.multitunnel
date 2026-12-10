package tunnel

import (
	"context"
	"errors"
	"net"
	"sync"
	"time"

	"org.agty.multitunnel/internal/mux"
	"org.agty.multitunnel/internal/protocol"
)

// ClientSession coordinates registration of separately dialed TLS connections.
// Its zero value is ready to use.
type ClientSession struct {
	mu       sync.Mutex
	id       protocol.SessionID
	creating chan struct{}
	engine   *mux.Session
	changed  chan struct{}
	active   int
	expiry   *time.Timer
}

func (session *ClientSession) Register(ctx context.Context, conn *ClientConn, token []byte) (protocol.SessionID, error) {
	var zero protocol.SessionID
	for {
		session.mu.Lock()
		id := session.id
		if id != zero {
			session.mu.Unlock()
			joined, err := conn.Register(ctx, id, token)
			if errors.Is(err, ErrSessionUnavailable) {
				session.mu.Lock()
				if session.id == id {
					session.expireLocked()
				}
				session.mu.Unlock()
			}
			return joined, err
		}
		if ready := session.creating; ready != nil {
			session.mu.Unlock()
			select {
			case <-ctx.Done():
				return zero, ctx.Err()
			case <-ready:
				continue
			}
		}
		session.creating = make(chan struct{})
		session.mu.Unlock()

		id, err := conn.Register(ctx, zero, token)
		session.mu.Lock()
		if err == nil {
			session.id = id
		}
		close(session.creating)
		session.creating = nil
		session.mu.Unlock()
		return id, err
	}
}

func (session *ClientSession) RunLink(parent context.Context, conn net.Conn, id protocol.SessionID) error {
	session.mu.Lock()
	if id == (protocol.SessionID{}) || id != session.id {
		session.mu.Unlock()
		return ErrSessionUnavailable
	}
	if session.engine == nil {
		session.engine = mux.NewSession(parent, id, nil)
		session.notifyLocked()
	}
	engine := session.engine
	if session.expiry != nil {
		session.expiry.Stop()
		session.expiry = nil
	}
	session.active++
	session.mu.Unlock()
	err := engine.RunLink(parent, conn, true)
	session.mu.Lock()
	defer session.mu.Unlock()
	if session.engine == engine {
		session.active--
		if session.active == 0 && parent.Err() == nil {
			var timer *time.Timer
			timer = time.AfterFunc(mux.RecoveryTimeout, func() {
				session.mu.Lock()
				defer session.mu.Unlock()
				if session.expiry == timer {
					session.expireLocked()
				}
			})
			session.expiry = timer
		}
	}
	return err
}

func (session *ClientSession) expireLocked() {
	session.id = protocol.SessionID{}
	session.active = 0
	if session.expiry != nil {
		session.expiry.Stop()
		session.expiry = nil
	}
	if session.engine != nil {
		session.engine.Close()
		session.engine = nil
	}
	session.notifyLocked()
}

// Open waits for a registered session, then requests a stream to target.
func (session *ClientSession) Open(ctx context.Context, target string) (*mux.Stream, error) {
	for {
		session.mu.Lock()
		engine := session.engine
		if session.changed == nil {
			session.changed = make(chan struct{})
		}
		changed := session.changed
		session.mu.Unlock()
		if engine != nil {
			return engine.Open(ctx, target)
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

func (session *ClientSession) notifyLocked() {
	if session.changed != nil {
		close(session.changed)
	}
	session.changed = make(chan struct{})
}
