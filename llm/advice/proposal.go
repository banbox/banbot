package advice

import (
	"slices"
	"strconv"
)

// MaxProposalInput is the largest user data of a proposal; a larger one is not asked, nothing is trimmed.
const MaxProposalInput = 8 << 10

// ProposalInput is what a proposal is asked about: the newest closed bars of one instrument, oldest first, the
// facts of the strategy and the account. Every source of proposals builds its Snapshot from it, so that a recording
// and its replay see the same input.
type ProposalInput struct {
	AsOfMS                      int64
	Closes, Highs, Lows         []float64
	Volumes                     []float64
	Facts                       map[string]float64
	EquityKnown                 bool
	Equity, Available, Drawdown float64
	Currency                    string
	ShareAmounts                bool // send account amounts, not only ratios
	MayOpenLong, MayOpenShort   bool
}

// ProposalSnapshot renders the input as ratios. The bars must hold positive prices.
func ProposalSnapshot(in ProposalInput) Snapshot {
	bars := map[string]any{"bars": len(in.Closes)}
	if len(in.Closes) > 1 && slices.Min(in.Closes) > 0 {
		DescribePrices(bars, in.Closes, in.Highs, in.Lows)
	}
	if n := len(in.Volumes); n > 0 {
		if mean, std := MeanStd(in.Volumes); mean > 0 {
			bars["volume_to_mean"] = Round6(in.Volumes[n-1] / mean)
			if std > 0 {
				bars["volume_deviation"] = Round6((in.Volumes[n-1] - mean) / std)
			}
		}
	}
	facts := map[string]any{}
	for name, value := range in.Facts {
		// eight significant digits: the last bits of a float may differ between two ways to the same number
		rounded, err := strconv.ParseFloat(strconv.FormatFloat(value, 'g', 8, 64), 64)
		if err != nil {
			rounded = value
		}
		facts[name] = rounded
	}
	account := map[string]any{"equity_known": in.EquityKnown}
	if in.EquityKnown && in.Equity > 0 {
		account["equity_drawdown"] = Round6(in.Drawdown)
		account["available_to_equity"] = Round6(in.Available / in.Equity)
		if in.ShareAmounts {
			account["equity"], account["available"], account["currency"] = Round6(in.Equity), Round6(in.Available), in.Currency
		}
	}
	return Snapshot{AsOfMS: in.AsOfMS, Market: map[string]any{"prices": bars, "facts": facts}, Account: account,
		Limits: map[string]any{"may_open_long": in.MayOpenLong, "may_open_short": in.MayOpenShort}}
}
