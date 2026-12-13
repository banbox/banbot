package account

// rawPrice converts a price of the fed (possibly adjusted) price space to the raw price orders trade at.
func (li *LedgerInst) RawPrice(price float64) float64 {
	if li != nil && li.Factor > 0 && li.Factor != 1 {
		return price / li.Factor
	}
	return price
}
