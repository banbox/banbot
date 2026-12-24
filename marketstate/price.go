package marketstate

// PriceExpireMS is the default staleness limit for cached prices.
const PriceExpireMS = int64(60000)

// PriceStrictExpireMS is the stricter staleness limit (10s) for callers that
// decide on the price instead of tolerating PriceExpireMS.
const PriceStrictExpireMS = int64(10000)

const Day10MSecs = int64(864000000)

// DecisionPriceMaxAgeMS is the oldest price a live runtime sizes an order, values an account, checks a limit or
// triggers from (SetDecisionBound). A caller asking for a tighter age (PriceExpireMS) keeps it. Older prices are
// only good for display, together with their time (LastKnownAt).
const DecisionPriceMaxAgeMS = int64(5 * 60000)

// StampMS is the time a price is recorded with: the venue's own time of the quote when it gives one, else the
// time it was received. A venue clock ahead of the host never makes a price look newer than its receipt.
func StampMS(receivedMS, venueMS int64) int64 {
	if venueMS > 0 && venueMS < receivedMS {
		return venueMS
	}
	return receivedMS
}
