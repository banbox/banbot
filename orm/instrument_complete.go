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
