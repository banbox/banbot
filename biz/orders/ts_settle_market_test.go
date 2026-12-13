package orders

import (
	"context"
	"testing"

	exacct "github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/ledger"
)

type portWithMarket struct{ exacct.SettlePort }

func (portWithMarket) SetMarketState(context.Context, ledger.AccountKey, string, ledger.MarketState) error {
	return nil
}

// The paper venue's market state has a sink on a dry run only, and a port without the message gives none.
func TestPaperMarketSinkSelection(t *testing.T) {
	withMessage := &exacct.RemoteSettle{Port: portWithMarket{}}
	without := &exacct.RemoteSettle{Port: struct{ exacct.SettlePort }{}}
	if paperMarketSink(nil, withMessage, true) == nil {
		t.Fatal("a dry run through a port with the message needs a sink")
	}
	if paperMarketSink(nil, withMessage, false) != nil {
		t.Fatal("a real account has no paper venue")
	}
	if paperMarketSink(nil, without, true) != nil {
		t.Fatal("a port without the message gives no sink")
	}
	if paperMarketSink(nil, nil, true) != nil {
		t.Fatal("no account: no sink")
	}
}
