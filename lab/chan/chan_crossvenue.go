package chanlab

import (
	"fmt"

	"github.com/banbox/banbot/pkg/stats"
)

type CrossVenueQuote struct {
	Venue, Asset, Currency                                                 string
	Bid, Ask, BidSize, AskSize, FeeRate, AvailableCash, AvailableInventory float64
	ObservedAtMS                                                           int64
}
type CrossVenueOpportunity struct {
	BuyVenue, SellVenue                               string
	Units, GrossProfit, Fees, TransferCost, NetProfit float64
}

// CrossVenueArbitrage compares actual same-asset/same-currency executable BBOs,
// capped by displayed depth and pre-funded per-venue cash/inventory. Transfer
// fees and an explicit net-profit floor are included. This is an opportunity
// calculator, not a claim of atomic settlement or eliminated venue credit risk.
func CrossVenueArbitrage(quotes []CrossVenueQuote, nowMS, maxAgeMS int64, units, transferRate, fixedTransferCost, minProfit float64) (CrossVenueOpportunity, bool, error) {
	if len(quotes) < 2 || len(quotes) > 1000 || nowMS <= 0 || maxAgeMS < 0 || !stats.IsFinite(units) || units <= 0 || !stats.IsFinite(transferRate) || transferRate < 0 || transferRate >= 1 || !stats.IsFinite(fixedTransferCost) || fixedTransferCost < 0 || !stats.IsFinite(minProfit) || minProfit < 0 {
		return CrossVenueOpportunity{}, false, fmt.Errorf("chan: invalid cross-venue limits")
	}
	for _, q := range quotes {
		if !validCrossVenueQuote(q, nowMS) {
			return CrossVenueOpportunity{}, false, fmt.Errorf("chan: invalid cross-venue quote")
		}
	}
	var best CrossVenueOpportunity
	found := false
	for _, buy := range quotes {
		for _, sell := range quotes {
			if !crossVenuePairEligible(buy, sell, nowMS, maxAgeMS, units) {
				continue
			}
			gross := units * (sell.Bid - buy.Ask)
			fees := units * (sell.Bid*sell.FeeRate + buy.Ask*buy.FeeRate)
			transfer := units*buy.Ask*transferRate + fixedTransferCost
			net := gross - fees - transfer
			if !stats.IsFinite(net) || !stats.IsFinite(gross) || !stats.IsFinite(fees) || !stats.IsFinite(transfer) {
				return CrossVenueOpportunity{}, false, fmt.Errorf("chan: cross-venue arithmetic overflow")
			}
			if net > minProfit && (!found || net > best.NetProfit) {
				best = CrossVenueOpportunity{buy.Venue, sell.Venue, units, gross, fees, transfer, net}
				found = true
			}
		}
	}
	return best, found, nil
}

func validCrossVenueQuote(q CrossVenueQuote, nowMS int64) bool {
	return !(q.Venue == "" || q.Asset == "" || q.Currency == "" || q.ObservedAtMS <= 0 || q.ObservedAtMS > nowMS || !stats.IsFinite(q.Bid) || !stats.IsFinite(q.Ask) || q.Bid <= 0 || q.Ask < q.Bid || !stats.IsFinite(q.BidSize) || q.BidSize < 0 || !stats.IsFinite(q.AskSize) || q.AskSize < 0 || !stats.IsFinite(q.FeeRate) || q.FeeRate < 0 || q.FeeRate >= 1 || !stats.IsFinite(q.AvailableCash) || q.AvailableCash < 0 || !stats.IsFinite(q.AvailableInventory) || q.AvailableInventory < 0)
}

// crossVenuePairEligible reports whether buying at buy's ask and selling at sell's bid is possible: distinct
// venues, same asset/currency, fresh quotes, enough displayed size, inventory and pre-funded cash for units.
func crossVenuePairEligible(buy, sell CrossVenueQuote, nowMS, maxAgeMS int64, units float64) bool {
	if buy.Venue == sell.Venue || buy.Asset != sell.Asset || buy.Currency != sell.Currency || nowMS-buy.ObservedAtMS > maxAgeMS || nowMS-sell.ObservedAtMS > maxAgeMS {
		return false
	}
	return !(buy.AskSize < units || sell.BidSize < units || sell.AvailableInventory < units || buy.AvailableCash < units*buy.Ask*(1+buy.FeeRate))
}
