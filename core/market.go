package core

// MarketRef is the identity of one configured market of a runtime: its label, rule profile, the ids of its data
// and trading venue and the venue market type. It is plain data for logs, reports and web payloads; the live
// market context (venue sessions, accounts) is exg.MarketCtx, reached from an instrument through the catalog.
type MarketRef struct {
	Label      string `json:"label"`
	Profile    string `json:"profile"`
	DataVenue  string `json:"data_venue"`
	TradeVenue string `json:"trade_venue,omitempty"` // "" = research / backtest only
	Type       string `json:"type,omitempty"`        // venue market type, "" = the venue's default
}

// MarketRefs returns the runtime's markets in label order. The slice is set once at construction: read only.
func (s *State) MarketRefs() []MarketRef {
	if s == nil {
		return nil
	}
	return s.Markets
}

// MarketRef returns a market by label.
func (s *State) MarketRef(label string) (MarketRef, bool) {
	if s != nil {
		for _, market := range s.Markets {
			if market.Label == label {
				return market, true
			}
		}
	}
	return MarketRef{}, false
}

// MarketLabels lists the labels of the runtime's markets in order.
func (s *State) MarketLabels() []string {
	if s == nil {
		return nil
	}
	labels := make([]string, 0, len(s.Markets))
	for _, market := range s.Markets {
		labels = append(labels, market.Label)
	}
	return labels
}
