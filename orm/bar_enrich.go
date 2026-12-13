package orm

// Kinds of enrichment: the capability whose daily records feed a group of family columns.
const (
	BarEnrichLimit  = "limit"  // price limits and reference close (banexg.PriceLimitFetcher)
	BarEnrichSettle = "settle" // settlement price and open interest (banexg.SettlementFetcher)
)

// NeedsEnrich reports whether the family has columns fed by daily reference records.
func (f *BarFamily) NeedsEnrich() bool {
	return f != nil && (len(f.Limits) > 0 || len(f.Settle) > 0)
}

// EnrichKinds lists the enrichment kinds (BarEnrich*) the family has columns for.
func (f *BarFamily) EnrichKinds() []string {
	if f == nil {
		return nil
	}
	var kinds []string
	if len(f.Limits) > 0 {
		kinds = append(kinds, BarEnrichLimit)
	}
	if len(f.Settle) > 0 {
		kinds = append(kinds, BarEnrichSettle)
	}
	return kinds
}

// enrichFields returns the columns of the family fed by one enrichment kind.
func (f *BarFamily) EnrichFields(kind string) []*BarField {
	if f == nil {
		return nil
	}
	switch kind {
	case BarEnrichLimit:
		return f.Limits
	case BarEnrichSettle:
		return f.Settle
	}
	return nil
}

// LimitBandFields names the columns of the family that hold the price band of the bar's trading day (fed by
// the upper and the lower price limit); empty for a family without such columns. A NULL or absent value of
// one of them means the band is unknown for that bar, not that the instrument has no limit.
func (f *BarFamily) LimitBandFields() []string {
	if f == nil {
		return nil
	}
	var names []string
	for _, field := range f.Limits {
		if field.Feed == BarFeedLimitUpper || field.Feed == BarFeedLimitLower {
			names = append(names, field.Name)
		}
	}
	return names
}
