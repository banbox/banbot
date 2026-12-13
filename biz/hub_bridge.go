package biz

import (
	exacct "github.com/banbox/banbot/execution/account"

	"context"
	"errors"
	"path/filepath"

	"github.com/banbox/banbot/execution/ledger"
)

// HubOrderBridgeConfig contains a remote command port, never an account owner,
// private exchange adapter, or execution ledger. StatePath is a private robot
// outbox/projection journal; the Hub remains the only execution authority.
type HubOrderBridgeConfig struct {
	Client        exacct.HubPort
	Account       ledger.AccountKey
	Bridge        SharedOrderBridgeConfig
	WriterID      string
	ExpectedEpoch map[ledger.StrategyID]uint64
	StatePath     string
	// LocalAccount marks a bridge whose Client is an in-process hub.LocalHubPort
	// serving the SAME account this runtime already borrows as SharedExecution
	// (biz.TSOrderMgr on an embedded account, hub.EmbeddedHub). It is the only case in which a
	// Hub bridge may coexist with SharedExecution; the replay TSOrderMgr is not built.
	// Nobody else observes public feeds then, so this manager forwards closed
	// bars to the account itself (UpdateByDataSeries).
	LocalAccount bool
	// Refused lists, by symbol, the instruments this account does not trade, each with the typed reason an
	// order on it is answered with: an instrument of a market another broker (or no broker) trades
	// (errs.CodeNotSupport), or one the account ledger cannot carry (*ledger.UnsupportedError).
	Refused map[string]error
	// Replay marks the bridge of a backtest (mixed factor + time-series replay): Client is an in-process port on
	// the account the runtime borrows (LocalAccount semantics) driven by the simulated clock, and the manager
	// commits in memory, sends inline and runs no goroutine (biz/orders ts_committer.go). StatePath is unused.
	Replay bool
	// SyncSend makes a strategy call wait for the owner's answer instead of handing the frozen command to the
	// asynchronous sender (hub_order_send.go). It exists for deterministic harnesses; a live runtime never sets it.
	SyncSend bool
}

func (c *HubOrderBridgeConfig) Validate() error {
	if c == nil || HubPortNil(c.Client) || c.WriterID == "" || (!c.Replay && !filepath.IsAbs(c.StatePath)) {
		return errors.New("biz: incomplete Hub order bridge")
	}
	if c.Replay && !c.LocalAccount {
		return errors.New("biz: replay Hub bridge requires a local account")
	}
	if c.LocalAccount {
		if _, ok := c.Client.(exacct.InProcessPort); !ok {
			return errors.New("biz: local-account Hub bridge requires an in-process Hub port")
		}
	}
	if err := c.Account.Validate(); err != nil {
		return err
	}
	b := c.Bridge
	b.QuoteContext = func(context.Context, string, int64) (ledger.VisibleQuote, error) {
		return ledger.VisibleQuote{}, nil
	}
	return b.Validate()
}

// HubPortNil reports a nil port, including a typed-nil pointer stored in the interface (a nil *HubClient or
// *LocalHubPort would otherwise pass == nil).
func HubPortNil(p exacct.HubPort) bool { return exacct.HubPortNil(p) }
