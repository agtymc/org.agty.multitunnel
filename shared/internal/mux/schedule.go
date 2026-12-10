package mux

import "time"

const (
	maxLinkInFlight = 256 * 1024
	maxLinkWeight   = 16
	defaultWeight   = 4
)

func (l *link) tryAcquire() bool {
	select {
	case <-l.dead:
		return false
	default:
	}
	select {
	case l.gate <- struct{}{}:
		return true
	default:
		return false
	}
}

func (s *Session) selectControlLinkLocked() *link {
	for offset := range s.links {
		i := (s.nextLink + offset) % len(s.links)
		l := s.links[i]
		if l.tryAcquire() {
			s.nextLink = i + 1
			return l
		}
	}
	return nil
}

// selectDataLinkLocked uses smooth weighted round robin among writable links.
// Each selected link reserves the payload bytes until ACK or abandonment.
func (s *Session) selectDataLinkLocked(size int, avoid *link) *link {
	var fastest float64
	for _, l := range s.links {
		fastest = max(fastest, l.rate)
	}
	var selected *link
	total := 0
	for _, l := range s.links {
		if l == avoid || l.inFlight+size > maxLinkInFlight || !l.tryAcquire() {
			continue
		}
		weight := l.schedulingWeight(fastest)
		l.weight += weight
		total += weight
		if selected == nil || l.weight > selected.weight {
			if selected != nil {
				<-selected.gate
			}
			selected = l
		} else {
			<-l.gate
		}
	}
	if selected != nil {
		selected.weight -= total
		selected.inFlight += size
	}
	return selected
}

func (l *link) schedulingWeight(fastest float64) int {
	weight := float64(defaultWeight)
	if l.rate > 0 && fastest > 0 {
		weight = max(1, maxLinkWeight*l.rate/fastest)
	}
	if l.rtt > 250*time.Millisecond {
		weight *= float64(250*time.Millisecond) / float64(l.rtt)
	}
	return max(1, int(weight))
}

func (l *link) observeRTT(elapsed time.Duration) {
	if l.rtt == 0 {
		l.rtt = elapsed
	} else {
		l.rtt += (elapsed - l.rtt) / 4
	}
}

func (s *Session) retransmissionDelay(l *link) time.Duration {
	if l == nil {
		return retransmitInterval
	}
	select {
	case <-l.dead:
		return 0
	default:
	}
	s.mu.Lock()
	rtt := l.rtt
	s.mu.Unlock()
	return max(retransmitInterval, 4*min(rtt, 3*time.Second))
}

func (s *Session) releaseData(l *link, size int, elapsed time.Duration) {
	if l == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	l.inFlight -= size
	if elapsed > 0 {
		l.observeRTT(elapsed)
		rate := float64(size) / elapsed.Seconds()
		if l.rate != 0 {
			rate = 0.75*l.rate + 0.25*rate
		}
		l.rate = rate
	}
	s.notifyLocked()
}
