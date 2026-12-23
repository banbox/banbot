package account

import "context"

// The report worker reconciles in cycles: refresh the working orders, fetch settlements, snapshot the venue.
// The account is unready from the first step to the last, but the steps are separate critical sections (they
// call the venue, and the funding fetch re-enters the borrow), so a command could be decided between two of
// them and refused as "not reconciled" although the cycle ends ready a moment later. A cycle therefore
// announces itself here and commands that need a ready account wait for it before they are decided. A cycle
// that fails or is skipped leaves the account unready: the waiting command is then refused as before.

// beginReconcileCycle opens a cycle and returns its idempotent end. Only the report worker (one goroutine)
// runs cycles, so at most one is open.
func (s *SharedAccount) beginReconcileCycle() (end func()) {
	done := make(chan struct{})
	s.Mu.Lock()
	wasReady := s.Ready
	s.Mu.Unlock()
	s.cycleMu.Lock()
	s.cycle, s.cycleWasReady = done, wasReady
	s.cycleMu.Unlock()
	ended := false
	return func() {
		if ended {
			return
		}
		ended = true
		s.cycleMu.Lock()
		if s.cycle == done {
			s.cycle = nil
		}
		s.cycleMu.Unlock()
		close(done)
	}
}

// readyForDisplay reports readiness as an operator sees it: a routine cycle of a ready account holds it unready
// for a moment, which commands wait out, so it is not shown as unready. The caller holds s.Mu.
func (s *SharedAccount) readyForDisplay() bool {
	if s.Ready {
		return true
	}
	s.cycleMu.Lock()
	defer s.cycleMu.Unlock()
	return s.cycle != nil && s.cycleWasReady
}

// awaitReconcileCycle blocks while a cycle is open; it gives up when either context ends.
func (s *SharedAccount) awaitReconcileCycle(owner, caller context.Context) error {
	s.cycleMu.Lock()
	cycle := s.cycle
	s.cycleMu.Unlock()
	if cycle == nil {
		return nil
	}
	select {
	case <-cycle:
		return nil
	case <-owner.Done():
		return ErrReleased
	case <-caller.Done():
		return caller.Err()
	}
}
