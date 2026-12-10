package diagnostics

import (
	"context"
	"errors"
	"testing"
	"time"

	"org.agty.multitunnel/internal/mux"
)

func TestSpeedTestRejectsOverlapAndCanBeCancelled(t *testing.T) {
	started := make(chan struct{})
	speed := NewSpeedTest(func(ctx context.Context) (*mux.Stream, error) {
		close(started)
		<-ctx.Done()
		return nil, ctx.Err()
	})
	if _, err := speed.Run(context.Background(), maxSpeedBytes+1); !errors.Is(err, ErrSpeedSize) {
		t.Fatalf("large speed test: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { _, err := speed.Run(ctx, 0); done <- err }()
	<-started
	if _, err := speed.Run(context.Background(), 0); !errors.Is(err, ErrSpeedBusy) {
		t.Fatalf("overlapping speed test: %v", err)
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("cancelled test: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("cancelled speed test continued running")
	}
}
