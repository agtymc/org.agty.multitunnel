package main

import (
	"context"

	"org.agty.multitunnel/internal/protocol"
)

// sessionRegistrar authenticates the token and creates a session for a zero ID
// or resolves the requested active session owned by the authenticated client.
type sessionRegistrar interface {
	// Register returns the session ID on success or a protocol refusal with a
	// zero ID. An internal error aborts registration and takes precedence.
	Register(ctx context.Context, requested protocol.SessionID, token []byte) (protocol.SessionID, protocol.HelloStatus, error)
}
