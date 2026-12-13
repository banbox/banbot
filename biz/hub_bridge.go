package biz

import (
	"context"
	"errors"
	"path/filepath"

	"github.com/banbox/banbot/execution"
)

// HubOrderBridgeConfig contains a remote command port, never an account owner,
// private exchange adapter, or execution ledger. StatePath is a private robot
// outbox/projection journal; the Hub remains the only execution authority.
type HubOrderBridgeConfig struct {
	Client        execution.HubPort
	Account       execution.AccountKey
	Bridge        SharedOrderBridgeConfig
	WriterID      string
	ExpectedEpoch map[execution.StrategyID]uint64
	StatePath     string
	// LocalAccount marks a bridge whose Client is an in-process execution.LocalHubPort
	// serving the SAME account this runtime already borrows as SharedExecution
	// (biz.HubOrderMgr on an embedded account, execution.EmbeddedHub). It is the only case in which a
	// Hub bridge may coexist with SharedExecution; no SharedOrderMgr is built.
	// Nobody else observes public feeds then, so this manager forwards closed
	// bars to the account itself (UpdateByDataSeries).
	LocalAccount bool
	// Refused lists, by symbol, the instruments this account does not trade, each with the typed reason an
	// order on it is answered with: an instrument of a market another broker (or no broker) trades
	// (errs.CodeNotSupport), or one the account ledger cannot carry (*execution.UnsupportedError).
	Refused map[string]error
	// SyncSend makes a strategy call wait for the owner's answer instead of handing the frozen command to the
	// asynchronous sender (hub_order_send.go). It exists for deterministic harnesses; a live runtime never sets it.
	SyncSend bool
}

func (c *HubOrderBridgeConfig) Validate() error {
	if c == nil || HubPortNil(c.Client) || c.WriterID == "" || !filepath.IsAbs(c.StatePath) {
		return errors.New("biz: incomplete Hub order bridge")
	}
	if c.LocalAccount {
		if _, ok := c.Client.(*execution.LocalHubPort); !ok {
			return errors.New("biz: local-account Hub bridge requires an in-process Hub port")
		}
	}
	if err := c.Account.Validate(); err != nil {
		return err
	}
	b := c.Bridge
	b.QuoteContext = func(context.Context, string, int64) (execution.VisibleQuote, error) {
		return execution.VisibleQuote{}, nil
	}
	return b.Validate()
}

// hubPortNil reports a nil port, including a typed-nil pointer stored in the
// interface (a nil *HubClient or *LocalHubPort would otherwise pass == nil).
func HubPortNil(p execution.HubPort) bool {
	switch v := p.(type) {
	case nil:
		return true
	case *execution.HubClient:
		return v == nil
	case *execution.LocalHubPort:
		return v == nil
	}
	return false
}
