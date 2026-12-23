package venue

// Fault injection of the simulated venue. A paper venue never fails by itself, so the recovery paths of an
// account whose venue refuses an exit or loses a stop could only be run against fakes. PaperFaults makes a paper
// account fail that way in a test. It is reachable from Go only, through *PaperAdapter: no configuration key, API
// or command sets it, and a live account has no PaperAdapter.

// PaperFaults are the failures a paper venue is told to have; the zero value is a venue without faults.
type PaperFaults struct {
	// RefuseExits refuses every reduce-only order sent while set (the refusal is not journaled).
	RefuseExits bool
	// LoseStops drops the stop-loss of every pending order command accepted while set: the order is opened or
	// stays open without a stop.
	LoseStops bool
}

// InjectFaults replaces the venue's injected failures.
func (a *PaperAdapter) InjectFaults(faults PaperFaults) { a.faults.Store(&faults) }

func (a *PaperAdapter) injected() PaperFaults {
	if f := a.faults.Load(); f != nil {
		return *f
	}
	return PaperFaults{}
}

// LosesStops is read by the account owner when it stores the protections of an order.
func (a *PaperAdapter) LosesStops() bool { return a.injected().LoseStops }
