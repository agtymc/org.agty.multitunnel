package mux

import (
	"context"
	"errors"
	"testing"
	"time"

	"org.agty.multitunnel/internal/protocol"
)

func TestWeightedRoundRobinFavorsConfirmedRateAndRTT(t *testing.T) {
	fast := &link{gate: make(chan struct{}, 1), rate: 800, rtt: 20 * time.Millisecond}
	slow := &link{gate: make(chan struct{}, 1), rate: 200, rtt: 500 * time.Millisecond}
	session := &Session{links: []*link{fast, slow}}
	counts := make(map[*link]int)
	for i := 0; i < 180; i++ {
		selected := session.selectDataLinkLocked(1024, nil)
		if selected == nil {
			t.Fatal("an idle link should be available")
		}
		counts[selected]++
		selected.inFlight -= 1024
		<-selected.gate
	}
	if counts[fast] != 160 || counts[slow] != 20 {
		t.Fatalf("got %d fast selections and %d slow selections", counts[fast], counts[slow])
	}
}

func TestBackgroundDataWaitsForForeground(t *testing.T) {
	s := NewSession(context.Background(), protocol.SessionID{1}, nil)
	defer s.Close()
	l := &link{gate: make(chan struct{}, 1), dead: make(chan struct{})}
	s.links = append(s.links, l)
	s.foreground = 1
	var selected bool
	assign := func(*link) bool { selected = true; return false }
	frame := protocol.Frame{Type: protocol.TypeData, StreamID: 1, Payload: []byte("test")}
	if err := s.sendFrame(context.Background(), frame, sendOptions{assign: assign, background: true}); !errors.Is(err, errLinkBusy) || selected {
		t.Fatalf("background acquired a link while foreground was ready: %v", err)
	}
	s.foreground = 0
	if err := s.sendFrame(context.Background(), frame, sendOptions{assign: assign, background: true}); err != nil || !selected {
		t.Fatalf("background could not use an idle link: %v", err)
	}
}

func TestSchedulerSkipsSaturatedLinkAndReroutesRetransmits(t *testing.T) {
	fast := &link{gate: make(chan struct{}, 1), rate: 800, inFlight: maxLinkInFlight}
	slow := &link{gate: make(chan struct{}, 1), rate: 200}
	session := &Session{links: []*link{fast, slow}}
	if got := session.selectDataLinkLocked(1024, nil); got != slow {
		t.Fatal("the in-flight cap should bypass the faster link")
	}
	<-slow.gate
	fast.inFlight = 0
	if got := session.selectDataLinkLocked(1024, fast); got != slow {
		t.Fatal("a retransmission should prefer a different available link")
	}
}

func TestRetransmissionDelayUsesLinkRTT(t *testing.T) {
	session := &Session{}
	l := &link{dead: make(chan struct{}), rtt: 2 * time.Second}
	if delay := session.retransmissionDelay(l); delay != 8*time.Second {
		t.Fatalf("slow link: got %v, want 8s", delay)
	}
	l.rtt = 20 * time.Second
	if delay := session.retransmissionDelay(l); delay != 12*time.Second {
		t.Fatalf("upper bound: got %v, want 12s", delay)
	}
	l.rtt = 10 * time.Millisecond
	if delay := session.retransmissionDelay(l); delay != time.Second {
		t.Fatalf("lower bound: got %v, want 1s", delay)
	}
	close(l.dead)
	if delay := session.retransmissionDelay(l); delay != 0 {
		t.Fatalf("closed link: got %v, want immediate retry", delay)
	}
}
