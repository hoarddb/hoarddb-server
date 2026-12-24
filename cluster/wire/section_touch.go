package wire

import "sync"

// sectionTouches makes the first touch of a pair on behalf of a declaration read that ran under a
// pair's lock and so could not make it itself (Node.missRefusalInSection, BUG-1332). The touch is
// Node.unprovenCause: it opens the pair's restart hold and raises its demand, both under the
// Handoff's lock, which may not be taken under a pair's.
//
// One goroutine runs while pairs are listed and ends when none is. The list holds each pair once,
// so it is bounded by the pairs this node owns and is empty at rest; nothing is kept per bucket.
type sectionTouches struct {
	mu      sync.Mutex
	pending map[pairKey]struct{}
	running bool
	stopped bool
	drained sync.WaitGroup
}

// add lists the pair for a touch, and starts the goroutine that makes it when none runs. After stop
// it does nothing.
func (s *sectionTouches) add(n *Node, slot uint16, db uint64) {
	s.mu.Lock()
	if s.stopped {
		s.mu.Unlock()
		return
	}
	if s.pending == nil {
		s.pending = make(map[pairKey]struct{})
	}
	s.pending[pairKey{slot, db}] = struct{}{}
	start := !s.running
	if start {
		s.running = true
		s.drained.Add(1)
	}
	s.mu.Unlock()
	if start {
		go s.drain(n)
	}
}

// drain touches the listed pairs until a look finds the list empty.
func (s *sectionTouches) drain(n *Node) {
	defer s.drained.Done()
	for {
		s.mu.Lock()
		if len(s.pending) == 0 || s.stopped {
			s.running = false
			s.mu.Unlock()
			return
		}
		listed := s.pending
		s.pending = nil
		s.mu.Unlock()
		for key := range listed {
			// The cause is the read's to report on its retry; here only the touch matters.
			n.unprovenCause(key.slot, key.db)
		}
	}
}

// stop ends the listing and waits for the goroutine, if one runs.
func (s *sectionTouches) stop() {
	s.mu.Lock()
	s.stopped = true
	s.mu.Unlock()
	s.drained.Wait()
}
