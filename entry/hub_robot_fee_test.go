package entry

import (
	"testing"

	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/venue"
	"github.com/banbox/banbot/market/rule"
)

// The "simulated without fees" warning is about the flat paper rate, which rule-bound instruments never pay.
func TestChargesPaperFee(t *testing.T) {
	plain := venue.BanexgInstrument{Symbol: "A"}
	ruled := venue.BanexgInstrument{Symbol: "B", Instrument: ledger.Instrument{Rules: &rule.RuleSet{}}}
	for _, tc := range []struct {
		units []venue.BanexgInstrument
		want  bool
	}{{nil, true}, {[]venue.BanexgInstrument{ruled}, false}, {[]venue.BanexgInstrument{ruled, plain}, true}} {
		if got := chargesPaperFee(tc.units); got != tc.want {
			t.Fatalf("chargesPaperFee(%v) = %v", tc.units, got)
		}
	}
}
