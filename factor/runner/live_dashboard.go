package runner

// DashboardStrategyPairs identifies a runner and whether its model state was readable.
type DashboardStrategyPairs struct {
	Strategy  string          `json:"strategy"`
	Available bool            `json:"available"`
	Pairs     []DashboardPair `json:"pairs"`
}

// DashboardPair is the builder's current model state for one pair or basket.
// Position is -1 for short spread, 0 for flat, and 1 for long spread.
type DashboardPair struct {
	Kind           string   `json:"kind"`
	ID             string   `json:"id"`
	Symbols        []string `json:"symbols"`
	Position       int      `json:"position"`
	ExitOnly       bool     `json:"exit_only"`
	Unavailable    string   `json:"unavailable,omitempty"`
	UnavailableLeg string   `json:"unavailable_leg,omitempty"`
}

// DashboardPairs copies current builder state on demand. A busy, stopped, or
// unsupported runner returns false. An available snapshot may have zero rows.
func (l *Live) DashboardPairs() ([]DashboardPair, bool) {
	observe := l.c.Observers
	// Observe uses workMu to decide whether to attempt execution. Taking it
	// here could suppress that attempt. The existing state lock guards the
	// build interval and the snapshot instead.
	if observe == nil || observe.DashboardPairs == nil || !l.mu.TryLock() {
		return nil, false
	}
	defer l.mu.Unlock()
	if l.stopped || l.dashboardBuilderBusy {
		return nil, false
	}
	return observe.DashboardPairs(), true
}
