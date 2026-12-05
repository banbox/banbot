package runner

import "slices"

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
	observe := l.c.observe
	// Observe uses workMu to decide whether to attempt execution. Taking it
	// here could suppress that attempt. The existing state lock guards the
	// build interval and the snapshot instead.
	if observe == nil || observe.dashboardPairs == nil || !l.mu.TryLock() {
		return nil, false
	}
	defer l.mu.Unlock()
	if l.stopped || l.dashboardBuilderBusy {
		return nil, false
	}
	return observe.dashboardPairs(), true
}

func (t *pairsTracker) dashboardPairs() []DashboardPair {
	rows := make([]DashboardPair, len(t.states))
	for i, state := range t.states {
		rows[i] = dashboardPair("static", t.names[i], state.pos, false, state.unavailable)
	}
	return rows
}

func dashboardPair(kind string, pair Pair, position int, exitOnly bool, unavailableLeg string) DashboardPair {
	row := DashboardPair{
		Kind: kind, ID: pair.Y + " / " + pair.X, Symbols: []string{pair.Y, pair.X},
		Position: position, ExitOnly: exitOnly,
	}
	if unavailableLeg != "" {
		row.Unavailable = "leg_unavailable"
		row.UnavailableLeg = unavailableLeg
	}
	return row
}

func (t *basketsTracker) dashboardPairs() []DashboardPair {
	rows := make([]DashboardPair, len(t.states))
	for i, state := range t.states {
		row := DashboardPair{
			Kind: "basket", ID: state.def.Name, Symbols: slices.Clone(state.def.Symbols),
			Position: state.pos,
		}
		if state.unavailable != "" {
			row.Unavailable = "leg_unavailable"
			row.UnavailableLeg = state.unavailable
		}
		rows[i] = row
	}
	return rows
}
