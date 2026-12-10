package mux

import (
	"testing"
	"time"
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
