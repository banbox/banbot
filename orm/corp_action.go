package orm

import "github.com/banbox/banexg"

// Corporate action types (CorpAction.Type), the names of banexg.
const (
	CorpDividend = banexg.CorpDividend // cash dividend: Cash per share
	CorpSplit    = banexg.CorpSplit    // split, reverse split, bonus issue: Ratio new shares per old share
	CorpRights   = banexg.CorpRights   // rights issue: Ratio new shares per old share at price Cash
)

// CorpAction is one corporate action of an instrument taking effect at ExMS (the ex-date, UTC ms). Actions are
// the source of truth of adjustment; factors are derived from them or published by the venue.
type CorpAction struct {
	Sid      int32   `json:"sid"`
	ExMS     int64   `json:"ex_ms"`
	Type     string  `json:"type"`
	Ratio    float64 `json:"ratio"`
	Cash     float64 `json:"cash"`
	Currency string  `json:"currency"`
	PayMS    int64   `json:"pay_ms"`
}
