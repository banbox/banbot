package orm

// factless reports whether a version carries identity and listing state only: no venue has described the
// instrument yet. That is a row carried over from the former exsymbol catalog, with or without the currencies
// derived from its symbol (symbolCurrencies). Such a row is completed by the first venue table that lists it.
func (s *Instrument) Factless() bool {
	if s == nil {
		return false
	}
	bare := &Instrument{Symbol: s.Symbol, Scope: s.Scope, Asset: s.Asset, Kind: s.Kind, Inverse: s.Inverse,
		Base: s.Base, Quote: s.Quote, Settle: s.Settle, ListMs: s.ListMs, DelistMs: s.DelistMs,
		UnderlyingSid: s.UnderlyingSid, RuleOverrides: s.RuleOverrides, Combined: s.Combined, AggRules: s.AggRules}
	return s.SameFacts(bare)
}

// MissingFacts names the facts a factless version lacks for a run that resolves instruments from the stored
// master alone: the currencies, the tick, the trading calendar and its time zone. nil for a version that has
// facts (Factless is false): its other gaps are the rule profile's to fill.
func (s *Instrument) MissingFacts() []string {
	if !s.Factless() {
		return nil
	}
	var out []string
	if s.Quote == "" {
		out = append(out, "quote")
	}
	if s.Settle == "" {
		out = append(out, "settle")
	}
	if s.Tick <= 0 && len(s.TickLadder) == 0 {
		out = append(out, "tick")
	}
	if s.CalendarID == "" {
		out = append(out, "calendar_id")
	}
	if s.TZ == "" {
		out = append(out, "tz")
	}
	return out
}
