package runtime

import (
	exacct "github.com/banbox/banbot/execution/account"

	"context"
	"fmt"
	"maps"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/core"
	hubpkg "github.com/banbox/banbot/execution/hub"
	"github.com/banbox/banbot/execution/ledger"
)

// Exec is the execution composition of a Runtime. Exactly one implementation is installed per Runtime, so the
// combinations of "owns a local ledger / borrows a shared account / talks to a Hub" are types, not flag sets:
//
//	localExec   orders run on this process's own ledger (backtest, dry-run, SDK-fenced production)
//	sharedExec  the runtime borrows a process-owned SharedAccount (account owner, market data); a backtest with a
//	            strategy bridge trades through a replay Hub port on that account (TSOrderMgr, replay committer)
//	hubExec     orders go through a Hub port: remote (no account) or embedded (the borrowed account)
type Exec interface {
	// binding is the biz-facing view of the composition.
	binding() biz.ExecBinding
	// bridge is the strategy/instrument bridge the runtime binds jobs against (nil: none).
	bridge() *biz.SharedOrderBridgeConfig
	// borrow is the borrowed shared account (nil: none).
	borrow() *exacct.SharedAccountBorrow
	// owner is the account-owner handle held by this runtime (nil: none).
	owner() *exacct.AccountHandle
	// liveData reports that the runtime ingests realtime market data itself under this composition.
	liveData() bool
	// holdsAccounts reports that the runtime keeps process-level account state (owner, borrow, fenced senders)
	// alive after it closes, so its Process stays registered.
	holdsAccounts() bool
	// stop runs inside Runtime.Stop before the scheduler and core are cancelled.
	stop()
}

// sharedExec holds an account-owner handle and, when SharedExecution was requested, the borrowed account.
type sharedExec struct {
	handle     *exacct.AccountHandle
	account    *exacct.SharedAccountBorrow  // nil: owner-only composition
	orderBr    *biz.SharedOrderBridgeConfig // strategy/instrument bridge of a backtest account
	replay     *biz.HubOrderBridgeConfig    // backtest: the replay Hub port TSOrderMgr trades through (orderBr != nil)
	marketData bool
}

func (e *sharedExec) binding() biz.ExecBinding {
	if e.account == nil {
		return biz.LocalExec()
	}
	if e.replay != nil {
		return biz.HubExec(e.replay, e.account)
	}
	return biz.SharedExec(e.account, e.orderBr)
}
func (e *sharedExec) bridge() *biz.SharedOrderBridgeConfig { return e.orderBr }
func (e *sharedExec) borrow() *exacct.SharedAccountBorrow  { return e.account }
func (e *sharedExec) owner() *exacct.AccountHandle         { return e.handle }
func (e *sharedExec) liveData() bool                       { return e.marketData && e.account != nil }
func (e *sharedExec) holdsAccounts() bool                  { return e.handle != nil }
func (e *sharedExec) stop() {
	if e.account != nil {
		e.account.Stop()
	}
}

// hubExec is the Hub composition. cfg is nil for a runtime that only reads public Hub market data. An embedded
// Hub (cfg.LocalAccount) additionally holds the account the Hub port serves.
type hubExec struct {
	cfg        *biz.HubOrderBridgeConfig
	shared     biz.SharedOrderBridgeConfig // runtime copy of cfg.Bridge (jobs, risk policy, quotes)
	hasBridge  bool
	embedded   sharedExec
	marketData bool // HubMarketData: public inputs come from the Hub
}

func (e *hubExec) binding() biz.ExecBinding {
	if e.cfg == nil {
		return biz.LocalExec()
	}
	return biz.HubExec(e.cfg, e.embedded.account)
}
func (e *hubExec) bridge() *biz.SharedOrderBridgeConfig {
	if !e.hasBridge {
		return nil
	}
	return &e.shared
}
func (e *hubExec) borrow() *exacct.SharedAccountBorrow { return e.embedded.account }
func (e *hubExec) owner() *exacct.AccountHandle        { return e.embedded.handle }
func (e *hubExec) liveData() bool                      { return e.marketData || e.embedded.liveData() }
func (e *hubExec) holdsAccounts() bool                 { return e.embedded.holdsAccounts() }
func (e *hubExec) stop()                               { e.embedded.stop() }

var (
	_ Exec = (*localExec)(nil)
	_ Exec = (*sharedExec)(nil)
	_ Exec = (*hubExec)(nil)
)

// validateExecOptions rejects execution options that do not form one legal composition. Each composition
// (Hub bridge, Hub public data, legacy, shared) is checked by its own rule in a fixed order.
func validateExecOptions(opts *Options, hasMarkets bool) error {
	if err := validateHubBridgeOptions(opts); err != nil {
		return err
	}
	if err := validateHubMarketDataOptions(opts, hasMarkets); err != nil {
		return err
	}
	if opts.SharedExecution != nil && opts.AccountOwnerKey == nil {
		return fmt.Errorf("runtime: shared execution requires AccountOwnerKey")
	}
	if err := validateLegacyExecOptions(opts, hasMarkets); err != nil {
		return err
	}
	if opts.SharedExecution != nil {
		if err := opts.SharedExecution.Validate(); err != nil {
			return err
		}
	}
	if opts.SharedMarketData && opts.SharedExecution == nil {
		return fmt.Errorf("runtime: shared market data requires shared execution composition")
	}
	if err := validateSharedBridgeOptions(opts); err != nil {
		return err
	}
	return validateOwnerFoundationOptions(opts, hasMarkets)
}

func validateHubBridgeOptions(opts *Options) error {
	if opts.HubOrderBridge != nil && opts.HubOrderBridge.LocalAccount {
		// The only SharedExecution + HubOrderBridge composition: an embedded
		// production robot whose Hub is an in-process port onto the very account
		// this runtime borrows (ords.TSOrderMgr over hub.EmbeddedHub). Nothing else may differ.
		bridge := opts.HubOrderBridge
		if opts.SharedExecution == nil || opts.AccountOwnerKey == nil || *opts.AccountOwnerKey != bridge.Account || opts.SharedOrderBridge != nil || opts.LegacyExecution != nil || opts.HubMarketData || !opts.SharedMarketData || opts.Env != core.RunEnvProd || opts.Mode != core.RunModeLive {
			return fmt.Errorf("runtime: local-account Hub bridge requires one production runtime borrowing the bridged account")
		}
		if err := bridge.Validate(); err != nil {
			return err
		}
	} else if opts.HubOrderBridge != nil {
		if opts.SharedExecution != nil || opts.SharedOrderBridge != nil || opts.LegacyExecution != nil || opts.AccountOwnerKey != nil || opts.SharedMarketData || (opts.Env != core.RunEnvProd && opts.Env != core.RunEnvDryRun) || opts.Mode != core.RunModeLive && opts.Mode != core.RunModeData {
			return fmt.Errorf("runtime: Hub bridge requires live/dry-run remote execution without local owner")
		}
		if err := opts.HubOrderBridge.Validate(); err != nil {
			return err
		}
	}
	return nil
}

func validateHubMarketDataOptions(opts *Options, hasMarkets bool) error {
	if opts.HubMarketData && (!hasMarkets || opts.SharedExecution != nil || opts.SharedOrderBridge != nil || opts.LegacyExecution != nil || opts.AccountOwnerKey != nil || opts.SharedMarketData || (opts.Env != core.RunEnvProd && opts.Env != core.RunEnvDryRun) || (opts.Mode != core.RunModeLive && opts.Mode != core.RunModeData)) {
		return fmt.Errorf("runtime: Hub public market data requires remote live/dry-run composition without local execution")
	}
	return nil
}

func validateLegacyExecOptions(opts *Options, hasMarkets bool) error {
	if opts.LegacyExecution != nil {
		if opts.SharedExecution != nil || opts.AccountOwnerKey != nil || !hasMarkets || opts.Env != core.RunEnvProd || opts.Mode != core.RunModeLive && opts.Mode != core.RunModeOther {
			return fmt.Errorf("runtime: legacy execution requires one production TS exchange and no shared ledger")
		}
		if err := opts.LegacyExecution.Validate(); err != nil {
			return err
		}
	}
	return nil
}

func validateSharedBridgeOptions(opts *Options) error {
	if opts.SharedOrderBridge != nil {
		if opts.SharedExecution == nil {
			return fmt.Errorf("runtime: shared legacy bridge requires shared execution")
		}
		// ords.TSOrderMgr is the backtest order manager. Live and dry-run
		// accounts trade through ords.TSOrderMgr (HubOrderBridge).
		if opts.Mode != core.RunModeBackTest {
			return fmt.Errorf("runtime: shared legacy bridge (SharedOrderMgr) is backtest-only; live accounts use a Hub order bridge")
		}
		if err := opts.SharedOrderBridge.Validate(); err != nil {
			return err
		}
	}
	return nil
}

func validateOwnerFoundationOptions(opts *Options, hasMarkets bool) error {
	if opts.AccountOwnerKey != nil {
		if err := opts.AccountOwnerKey.Validate(); err != nil {
			return err
		}
		if (hasMarkets && !opts.SharedMarketData && opts.SharedOrderBridge == nil) || (opts.Mode != "" && opts.Mode != core.RunModeOther && !(opts.SharedMarketData && opts.Mode == core.RunModeLive) && opts.SharedOrderBridge == nil) || (opts.Env == core.RunEnvProd && (opts.SharedExecution == nil || !opts.SharedExecution.AuthoritativeSnapshot || (!opts.SharedMarketData && opts.SharedOrderBridge == nil))) {
			return fmt.Errorf("runtime: account owner foundation supports non-trading composition only; shared trading bridge is not installed")
		}
	}
	return nil
}

// composeExec acquires what the options ask for (fenced venue sessions, account owner, shared account, risk
// policy) and returns the one Exec describing it. The runtime's close hooks release every acquisition. On error
// the Exec still describes what was acquired so far (Stop reaches it); the caller closes the runtime.
func (p *Process) composeExec(runtime *Runtime, opts *Options) (Exec, error) {
	if opts.HubOrderBridge != nil || opts.HubMarketData {
		hub := &hubExec{cfg: opts.HubOrderBridge, marketData: opts.HubMarketData}
		if opts.HubOrderBridge != nil {
			hub.shared, hub.hasBridge = opts.HubOrderBridge.Bridge, true
		}
		if opts.AccountOwnerKey == nil {
			return hub, nil
		}
		// embedded Hub: the port serves the account this runtime borrows
		acct, err := p.acquireOwnedAccount(runtime, opts, hub.bridge())
		hub.embedded = acct
		return hub, err
	}
	if opts.AccountOwnerKey == nil {
		return &localExec{fenced: opts.LegacyExecution != nil}, nil
	}
	acct, err := p.acquireOwnedAccount(runtime, opts, opts.SharedOrderBridge)
	return &acct, err
}

// acquireOwnedAccount takes the account-owner handle of opts.AccountOwnerKey and, when SharedExecution was
// requested, borrows the process-owned account and registers the bridge's risk policy and quote source on it.
func (p *Process) acquireOwnedAccount(runtime *Runtime, opts *Options, bridge *biz.SharedOrderBridgeConfig) (sharedExec, error) {
	var acct sharedExec
	handle, err := p.accountOwners.Acquire(*opts.AccountOwnerKey)
	if err != nil {
		return acct, err
	}
	acct.handle = handle
	runtime.OnClose(handle.Release)
	if opts.SharedExecution == nil {
		return acct, nil
	}
	if opts.SharedExecution.Calendars == nil && runtime.Symbols != nil {
		// the account counts the settlement date of a bond trade by the runtime's calendars
		opts.SharedExecution.Calendars = runtime.Symbols.Calendars().ByID
	}
	acct.account, err = p.acquireSharedAccount(*opts.AccountOwnerKey, *opts.SharedExecution)
	if err != nil {
		return acct, err
	}
	runtime.OnClose(acct.account.Release)
	acct.marketData = opts.SharedMarketData
	if opts.HubOrderBridge == nil || !opts.HubOrderBridge.LocalAccount {
		acct.orderBr = opts.SharedOrderBridge
	}
	if bridge != nil {
		if err := registerBridgeOnAccount(runtime, acct.account, bridge); err != nil {
			return acct, err
		}
	}
	if acct.orderBr != nil && opts.Mode == core.RunModeBackTest {
		if acct.replay, err = replayBridge(runtime, acct.account, *opts.AccountOwnerKey, acct.orderBr); err != nil {
			return acct, err
		}
	}
	return acct, nil
}

// registerBridgeOnAccount registers the bridge's risk policy (limited to its known strategies) and its quote
// source on the borrowed account.
func registerBridgeOnAccount(runtime *Runtime, account *exacct.SharedAccountBorrow, bridge *biz.SharedOrderBridgeConfig) error {
	risk := bridge.Risk
	risk.StrategyGrossLimits = maps.Clone(bridge.Risk.StrategyGrossLimits)
	known := map[ledger.StrategyID]bool{}
	for _, binding := range bridge.Strategies {
		known[binding.ID] = true
	}
	for id := range risk.StrategyGrossLimits {
		if !known[id] {
			delete(risk.StrategyGrossLimits, id)
		}
	}
	if err := account.RegisterRiskPolicy("shared-risk-v1", risk); err != nil {
		return err
	}
	instruments := make([]ledger.Instrument, 0, len(bridge.Instruments))
	for _, instrument := range bridge.Instruments {
		instruments = append(instruments, instrument)
	}
	return account.RegisterAccountQuotes(instruments, func(ctx context.Context, id string, now int64) (ledger.VisibleQuote, error) {
		if bridge.QuoteContext != nil {
			return bridge.QuoteContext(ctx, id, now)
		}
		return bridge.Quote(id, now)
	}, runtime.Clock.TimeMS)
}

// replayBridge builds the Hub bridge of a backtest account: an in-process replay Hub on the borrowed account,
// driven by the runtime's simulated clock, closed with the runtime. The order manager built on it commits in memory
// and sends inline (biz/orders ts_committer.go).
func replayBridge(runtime *Runtime, account *exacct.SharedAccountBorrow, key ledger.AccountKey, bridge *biz.SharedOrderBridgeConfig) (*biz.HubOrderBridgeConfig, error) {
	replay, err := hubpkg.NewReplayHub(context.Background(), account.Service(), runtime.Clock.TimeMS)
	if err != nil {
		return nil, err
	}
	runtime.OnClose(func() { replay.Close() })
	return &biz.HubOrderBridgeConfig{Client: replay.Port(), Account: key, Bridge: *bridge, WriterID: "replay/" + key.Account, LocalAccount: true, Replay: true}, nil
}
