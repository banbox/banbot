package entry

import (
	exacct "github.com/banbox/banbot/execution/account"

	"context"
	"errors"
	"fmt"
	"io"
	"net/url"
	"path/filepath"
	"slices"
	"sort"

	"github.com/banbox/banbot/execution/ledger"

	ords "github.com/banbox/banbot/biz/orders"
	trd "github.com/banbox/banbot/biz/trader"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	datasource "github.com/banbox/banbot/data/source"
	"github.com/banbox/banbot/execution/dnum"
	exgmarket "github.com/banbox/banbot/exg/market"
	faccount "github.com/banbox/banbot/factor/account"
	"github.com/banbox/banbot/factor/backtest"
	fcore "github.com/banbox/banbot/factor/core"
	finput "github.com/banbox/banbot/factor/input"
	"github.com/banbox/banbot/factor/research"
	"github.com/banbox/banbot/factor/runner"
	"github.com/banbox/banbot/orm"
	runtimepkg "github.com/banbox/banbot/runtime"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// mixedConsumer is one account's TS runtime, fed by the shared historical batches.
type mixedConsumer struct {
	task    *runtimepkg.Runtime
	trader  trd.Trader
	quotes  map[string]ledger.VisibleQuote
	base    runner.Config
	account string
}

// sharedReplay carries the state of one replayMixedEngines call between plan, assemble, run and finalize.
type sharedReplay struct {
	ctx           context.Context
	spec          *config.Spec
	snapshot      *config.Spec
	markets       *exgmarket.Markets
	u             *config.Config
	p             *runtimepkg.Process
	root          *Root // nil: the replay shares no script wiring
	exchange      banexg.Venue
	configs       []runner.Config
	guests        []ReplayGuest
	sinks         []runner.Sink
	accounts      map[string]replayAccount
	accountNames  []string
	consumers     []mixedConsumer
	subscriptions []*orm.Subscription
	tsUnits       map[int32]ledger.Instrument
	tsSymbols     map[int32]*orm.Instrument
	// closers run in reverse registration order, like the defers they replace
	closers []func() error
}

// mixedAccountAssembly is the per-account state of the assemble step.
type mixedAccountAssembly struct {
	account string
	owner   replayAccount
	cfg     *config.Config
	base    runner.Config
	quotes  map[string]ledger.VisibleQuote
	bridge  *biz.SharedOrderBridgeConfig
	pairs   []string
}

// planMixedReplay validates the configs and derives the single replay venue.
func planMixedReplay(markets *exgmarket.Markets, configs []runner.Config) (banexg.Venue, []runner.Config, error) {
	if len(configs) == 0 || configs[0].Mode != runner.Events {
		return nil, nil, errors.New("mixed backtest requires execution.mode: events")
	}
	sole, soleErr := markets.Sole("mixed factor backtest")
	if soleErr != nil {
		if soleErr.Code == errs.CodeNotSupport {
			return nil, nil, errs.NewMsg(errs.CodeNotSupport, "%s; configure only the market to replay in `markets`", soleErr.Message())
		}
		return nil, nil, soleErr
	}
	exchange := sole.PaperExchange()
	configs = append([]runner.Config(nil), configs...)
	for index, cfg := range configs {
		if err := runner.ValidateReplayConfig(cfg, true); err != nil {
			return nil, nil, err
		}
		prepared, err := runner.PreparePortfolioConfig(cfg)
		if err != nil {
			return nil, nil, err
		}
		configs[index] = prepared
	}
	return exchange, configs, nil
}

// closeAll runs the registered closers in reverse order and joins their errors into resultErr.
func (rp *sharedReplay) closeAll(resultErr *error) {
	for i := len(rp.closers) - 1; i >= 0; i-- {
		*resultErr = errors.Join(*resultErr, rp.closers[i]())
	}
}

// replayMixedEngines replays factor and time-series strategies over one shared account owner. The shared
// execution composition drives ONE trading venue: markets must be a single market (typed error of Markets.Sole).
func replayMixedEngines(ctx context.Context, root *Root, spec *config.Spec, snapshot *config.Spec, markets *exgmarket.Markets, configs []runner.Config, guests []ReplayGuest, writer io.Writer) (results []runner.Result, resultErr error) {
	exchange, configs, err := planMixedReplay(markets, configs)
	if err != nil {
		return nil, err
	}
	rp := &sharedReplay{ctx: ctx, guests: guests, spec: spec, snapshot: snapshot, markets: markets, u: spec.View(), p: root.NewProcess(), root: root, exchange: exchange, configs: configs,
		accounts: map[string]replayAccount{}, tsUnits: map[int32]ledger.Instrument{}, tsSymbols: map[int32]*orm.Instrument{}}
	p := rp.p
	rp.closers = append(rp.closers, func() error { p.Close(); return p.CloseError() })
	defer rp.closeAll(&resultErr)
	if err := rp.assemble(); err != nil {
		return nil, err
	}
	results, err = rp.run(writer)
	if err != nil {
		return results, err
	}
	return rp.finalize(results)
}

// assemble builds the account owners, sinks, bridges and TS runtimes, then wires the execution inputs.
func (rp *sharedReplay) assemble() error {
	// TS strategies in a mixed replay may be js: scripts; borrow the shared script wiring.
	if rp.snapshot != nil {
		scripts, scriptErr := rp.root.installScriptHost(rp.snapshot.DataDir())
		if scriptErr != nil {
			return scriptErr
		}
		scripts.attach(rp.p)
	}
	sinks, cleanup, err := runner.NewPaperSinksWithAccounts(rp.ctx, rp.configs, func(key ledger.AccountKey, opts exacct.SharedExecutionOptions) (*exacct.SharedAccountBorrow, error) {
		rp.accounts[key.Account] = replayAccount{key: key, opts: opts}
		return rp.p.BorrowAccount(key, opts)
	})
	if err != nil {
		return err
	}
	rp.sinks = sinks
	rp.closers = append(rp.closers, cleanup)
	for _, guest := range rp.guests {
		if err := guest.joinReplay(rp); err != nil {
			return err
		}
	}
	if len(rp.consumers) == 0 {
		return errors.New("mixed replay: no TS strategies were assembled")
	}
	if err := rp.wireExecution(); err != nil {
		return err
	}
	rp.attachObservers()
	return nil
}

func (rp *sharedReplay) openTSOnlyAccounts() error {
	for _, policy := range rp.u.Policies {
		account := policyAccount(rp.u, policy)
		if policy.Engine != config.EngineTimeSeries {
			continue
		}
		if _, exists := rp.accounts[account]; exists {
			continue
		}
		base, err := rp.tsOnlyAccountConfig(policy, account)
		if err != nil {
			return err
		}
		paperSink, close, err := runner.NewPaperSinkWithAccount(rp.ctx, base, func(key ledger.AccountKey, opts exacct.SharedExecutionOptions) (*exacct.SharedAccountBorrow, error) {
			rp.accounts[account] = replayAccount{key: key, opts: opts, base: base, seededStrategy: base.StrategyID}
			return rp.p.BorrowAccount(key, opts)
		})
		if err != nil {
			return err
		}
		owner := rp.accounts[account]
		owner.paperSink = paperSink
		rp.accounts[account] = owner
		rp.closers = append(rp.closers, close)
	}
	return nil
}

// tsOnlyAccountConfig derives the runner config seeding an account that only runs TS strategies.
func (rp *sharedReplay) tsOnlyAccountConfig(policy *config.RunPolicyConfig, account string) (runner.Config, error) {
	u := rp.u
	base := rp.configs[0]
	base.AccountID = account
	base.StrategyID = policy.StrategyID
	if base.StrategyID == "" {
		base.StrategyID = policy.ID()
	}
	capital := base.AccountInitialNAV
	if capital == 0 {
		capital = base.InitialNAV
	}
	base.AccountInitialNAV, base.InitialNAV = capital, capital*policyCapitalWeight(u, policy, account)
	base.Execution.StorePath, base.Execution.SenderLeaseDir, base.Execution.HistoryPath = "", "", ""
	var err error
	base.Execution.HistoryPath, err = accountHistoryPath(rp.spec, account)
	if err != nil {
		return base, err
	}
	settings := map[string]any{}
	for key, value := range u.AccountExecution[account] {
		switch key {
		case "margin_rate", "max_account_margin", "max_virtual_gross", "strategy_gross_limit", "instruments":
			settings[key] = value
		}
	}
	if err := decodeFactorFields(settings, &base.Execution); err != nil {
		return base, err
	}
	return base, nil
}

// newAccountAssembly clones the runtime config of one account and builds its quote-backed order bridge.
func (rp *sharedReplay) newAccountAssembly(account string) *mixedAccountAssembly {
	owner := rp.accounts[account]
	cfg := rp.snapshot.View().CloneForRun()
	cfg.Policies = nil
	cfg.Accounts = map[string]*config.AccountConfig{account: {}}
	if original := rp.snapshot.View().Accounts[account]; original != nil {
		cfg.Accounts = map[string]*config.AccountConfig{account: original.Clone()}
	}
	base := owner.base
	for _, c := range rp.configs {
		if c.AccountID == account {
			base = c
			break
		}
	}
	owner.base = base
	rp.accounts[account] = owner
	quotes := map[string]ledger.VisibleQuote{}
	risk := ledger.PortfolioRisk{MarginRate: base.Execution.MarginRate, MaxAccountMargin: base.Execution.MaxAccountMargin, MaxVirtualGross: base.Execution.MaxVirtualGross, StrategyGrossLimits: map[ledger.StrategyID]dnum.Dec{}}
	bridge := &biz.SharedOrderBridgeConfig{Version: "v1", Instruments: map[string]ledger.Instrument{}, Strategies: map[string]biz.SharedStrategyBinding{}, Risk: risk, IntentTTLMS: base.ExpiryMS,
		Quote: func(id string, _ int64) (ledger.VisibleQuote, error) {
			q, ok := quotes[id]
			if !ok {
				return q, fmt.Errorf("mixed replay: no visible quote for %s", id)
			}
			return q, nil
		}}
	for _, instrument := range base.Execution.Instruments {
		bridge.Instruments[instrument.ID] = instrument
	}
	for _, c := range rp.configs {
		if c.AccountID == account {
			for _, instrument := range c.Execution.Instruments {
				bridge.Instruments[instrument.ID] = instrument
			}
		}
	}
	return &mixedAccountAssembly{account: account, owner: owner, cfg: cfg, base: base, quotes: quotes, bridge: bridge}
}

// bindTSPolicies registers the account's TS policies in the bridge and funds their strategy allocations.
func (rp *sharedReplay) bindTSPolicies(ac *mixedAccountAssembly) error {
	u, cfg, base, bridge, owner := rp.u, ac.cfg, ac.base, ac.bridge, ac.owner
	for _, policy := range u.Policies {
		if policy.Engine != config.EngineTimeSeries || policyAccount(u, policy) != ac.account {
			continue
		}
		if _, registered := strat.GetStrategyFactory(policy.Name); !registered {
			return fmt.Errorf("mixed replay: TS strategy %s is not registered", policy.Name)
		}
		cfg.Policies = append(cfg.Policies, policy.Clone())
		id := policy.StrategyID
		if id == "" {
			id = policy.ID()
		}
		capital := base.AccountInitialNAV
		if capital == 0 {
			capital = base.InitialNAV
		}
		nav := dnum.NewFromFloat(capital * policyCapitalWeight(u, policy, ac.account))
		if !nav.IsPositive() {
			return errors.New("mixed replay: TS capital allocation must be positive")
		}
		stake := dnum.NewFromFloat(cfg.StakePct / 100)
		if stake.IsZero() && cfg.StakeAmount > 0 {
			stake = dnum.NewFromFloat(cfg.StakeAmount).Div(nav)
		}
		bridge.Strategies[policy.ID()] = biz.SharedStrategyBinding{ID: ledger.StrategyID(id), StakeNAVFraction: stake, MaxNotional: base.Execution.StrategyGrossLimit}
		bridge.Risk.StrategyGrossLimits[ledger.StrategyID(id)] = base.Execution.StrategyGrossLimit
		borrow, err := rp.p.BorrowAccount(owner.key, owner.opts)
		if err != nil {
			return err
		}
		if id != owner.seededStrategy {
			err = borrow.CashEvent(ledger.CashEvent{ID: "paper-ts-allocation:" + id, Kind: ledger.CapitalTransfer, Postings: []ledger.CashPosting{{Amount: nav.Neg()}, {Strategy: ledger.StrategyID(id), Amount: nav}}})
		}
		borrow.Release()
		if err != nil {
			return err
		}
	}
	return nil
}

// admitBridgePairs adds the configured TS pair candidates to the bridge; runtime construction freezes it.
func (rp *sharedReplay) admitBridgePairs(ac *mixedAccountAssembly) error {
	pairs := append([]string(nil), ac.cfg.Pairs...)
	for _, policy := range ac.cfg.Policies {
		pairs = append(pairs, policy.Pairs...)
	}
	if len(pairs) == 0 {
		for symbol := range ac.bridge.Instruments {
			pairs = append(pairs, symbol)
		}
	}
	sort.Strings(pairs)
	pairs = slices.Compact(pairs)
	for _, pair := range pairs {
		if _, exists := ac.bridge.Instruments[pair]; exists {
			continue
		}
		unit, err := mixedReplayInstrument(rp.exchange, pair, ac.base.Manifest.Currency)
		if err != nil {
			return err
		}
		ac.bridge.Instruments[pair] = unit
	}
	ac.pairs = pairs
	return nil
}

// assembleAccount builds one account's TS runtime and trader; it returns nil when the account has no TS policy.
func (rp *sharedReplay) assembleAccount(account string) (*mixedConsumer, error) {
	ac := rp.newAccountAssembly(account)
	if err := rp.bindTSPolicies(ac); err != nil {
		return nil, err
	}
	if len(ac.cfg.Policies) == 0 {
		return nil, nil
	}
	if err := rp.admitBridgePairs(ac); err != nil {
		return nil, err
	}
	rt, err := rp.newAccountRuntime(ac)
	if err != nil {
		return nil, err
	}
	rp.closers = append(rp.closers, func() error { rt.Shutdown(); return nil })
	if err := rp.cacheRuntimeSymbols(rt, ac.base); err != nil {
		return nil, err
	}
	if err := rp.loadTSJobs(rt, ac); err != nil {
		return nil, err
	}
	trader, traderErr := trd.NewTrader(rt.BizDeps())
	if traderErr != nil {
		return nil, traderErr
	}
	return &mixedConsumer{task: rt, trader: trader, quotes: ac.quotes, base: ac.base, account: account}, nil
}

func (rp *sharedReplay) newAccountRuntime(ac *mixedAccountAssembly) (*runtimepkg.Runtime, error) {
	start := rp.configs[0].Chunks
	if rp.configs[0].HistoricalInput != nil {
		start = rp.configs[0].HistoricalInput.Ranges()
	}
	owner := ac.owner
	return rp.p.NewRuntime(runtimepkg.Options{Context: rp.ctx, Config: ac.cfg, DataDir: rp.snapshot.DataDir(), StrategyDir: rp.snapshot.StrategyDir(), Mode: core.RunModeBackTest, Env: core.RunEnvDryRun, StartAt: start[0].From, Markets: accountMarketsView(rp.markets, &accountVenue{Account: owner.key.Account, Markets: rp.markets.List()}), NetDisable: true, AccountOwnerKey: &owner.key, SharedExecution: &owner.opts, SharedOrderBridge: ac.bridge})
}

// cacheRuntimeSymbols seeds the runtime's symbol identities from the storage catalog and the archives' SIDMap,
// then runs the start-up market sync.
func (rp *sharedReplay) cacheRuntimeSymbols(rt *runtimepkg.Runtime, base runner.Config) error {
	info := rp.exchange.Info()
	// The storage catalog owns ordinary pair SIDs, including symbols outside
	// the factor universe. Archives provide identities through SIDMap below.
	for _, c := range rp.configs {
		if input, ok := c.HistoricalInput.(*factorStorageInput); ok {
			for _, symbol := range input.assembly.runtime.Symbols.ListSession(info.ID, info.MarketType) {
				if err := rt.Symbols.CacheChecked(symbol); err != nil {
					return err
				}
			}
		}
	}
	for _, c := range append(append([]runner.Config(nil), rp.configs...), base) {
		for sid, symbol := range c.Snapshot.SIDMap {
			// the storage catalog already describes the SIDs it owns; the venue describes the rest
			if known := rt.Symbols.BySID(sid); known != nil && known.Symbol == symbol {
				continue
			}
			market, err := rp.exchange.GetMarket(symbol)
			if err != nil {
				return err
			}
			ins, insErr := orm.NewInstrument(info.ID, info, market)
			if insErr != nil {
				return insErr
			}
			ins.ID = sid
			if err := rt.Symbols.CacheChecked(ins); err != nil {
				return err
			}
		}
	}
	// start-up sync of the runtime's markets (Runtime.SyncMarkets): the venue's instruments join the
	// identities cached above, and the configured names become canonical symbols
	if _, syncErr := rt.SyncMarkets(rp.ctx); syncErr != nil {
		return syncErr
	}
	return nil
}

// loadTSJobs loads the TS jobs of one runtime, binds them to the shared order manager and collects their subscriptions.
func (rp *sharedReplay) loadTSJobs(rt *runtimepkg.Runtime, ac *mixedAccountAssembly) error {
	instruments, err := mixedPairs(rt, ac.pairs)
	if err != nil {
		return err
	}
	scores, err := mixedTimeFrameScores(rt, instruments)
	if err != nil {
		return err
	}
	biz.InitFakeWallets(rt.BizDeps())
	ords.InitBridgeOrderMgr(rt.BizDeps(), nil)
	if _, _, err := rt.Strategies.LoadJobs(instruments, scores, rt.Orders); err != nil {
		return err
	}
	manager, ok := biz.GetOdMgr(rt.Trading, ac.account).(*ords.TSOrderMgr)
	if !ok {
		return errors.New("mixed replay: TS order manager is required")
	}
	if err := manager.BindJobs(rt.Strategies.CollectJobs()); err != nil {
		return err
	}
	for _, job := range rt.Strategies.CollectJobs() {
		unit := ac.bridge.Instruments[job.Ins.Symbol]
		if previous, exists := rp.tsUnits[job.Ins.ID]; exists && !sameFactorInstrument(previous, unit) {
			return fmt.Errorf("mixed replay: conflicting TS execution unit for SID %d", job.Ins.ID)
		}
		rp.tsUnits[job.Ins.ID], rp.tsSymbols[job.Ins.ID] = unit, job.Ins
		rp.subscriptions = append(rp.subscriptions, &orm.Subscription{Source: orm.SeriesSourceKline, Ins: job.Ins, TimeFrame: job.TimeFrame, WarmupNum: job.Strat.WarmupNum})
		for _, sub := range strat.CollectDataSubsWithSymbolState(rt.Symbols, job) {
			if sub.Source == orm.SeriesSourceDerived {
				continue
			}
			copySub := *sub
			rp.subscriptions = append(rp.subscriptions, &copySub)
		}
	}
	return nil
}

// wireExecution makes every sink recognize the TS units and extends the storage inputs with the TS subscriptions.
// Every factor reader consumes the immutable union stream. Its execution sink must recognize TS quotes/funding,
// while its DAG universe stays intact.
func (rp *sharedReplay) wireExecution() error {
	var storageCatalog *datasource.DataSourceCatalog
	for _, c := range rp.configs {
		if input, ok := c.HistoricalInput.(*factorStorageInput); ok && input.assembly != nil && input.assembly.runtime != nil {
			storageCatalog = input.assembly.runtime.Catalog
			break
		}
	}
	configs := rp.configs
	for i := range configs {
		units, err := mergeMixedReplayUnits(configs[i].Execution.Instruments, rp.tsUnits)
		if err != nil {
			return err
		}
		configs[i].Execution.Instruments = units
		sink := rp.sinks[i].(*faccount.AccountSink)
		sink.Instruments = units
		if err := sink.RegisterExecution(rp.ctx); err != nil {
			return err
		}
		for _, symbol := range rp.tsSymbols {
			rp.subscriptions = append(rp.subscriptions, mixedReplayExecutionSubscriptions(configs[i], storageCatalog, symbol)...)
		}
	}
	for _, consumer := range rp.consumers {
		owner := rp.accounts[consumer.account]
		if owner.paperSink == nil {
			continue
		}
		units, err := mergeMixedReplayUnits(owner.paperSink.Instruments, rp.tsUnits)
		if err != nil {
			return err
		}
		owner.paperSink.Instruments = units
		if err := owner.paperSink.RegisterExecution(rp.ctx); err != nil {
			return err
		}
		cat := storageCatalog
		if cat == nil && consumer.task != nil {
			cat = consumer.task.Catalog
		}
		for _, symbol := range rp.tsSymbols {
			rp.subscriptions = append(rp.subscriptions, mixedReplayExecutionSubscriptions(consumer.base, cat, symbol)...)
		}
	}
	extended, err := extendFactorStorageInputs(rp.ctx, configs, rp.subscriptions)
	if err != nil {
		return err
	}
	rp.configs = extended
	return nil
}

// attachObservers chains the TS consumers onto each account's first CS config.
// Each account's first CS consumer advances only that account's TS jobs.
// A CS runner cannot advance another account's clock before its decision.
func (rp *sharedReplay) attachObservers() {
	configs := rp.configs
	observedAccounts := map[string]bool{}
	for i := range configs {
		account := configs[i].AccountID
		if observedAccounts[account] {
			continue
		}
		observedAccounts[account] = true
		var selected []mixedConsumer
		for _, consumer := range rp.consumers {
			if consumer.account == account || i == 0 && rp.accounts[consumer.account].seededStrategy != "" {
				selected = append(selected, consumer)
			}
		}
		if len(selected) == 0 {
			continue
		}
		observer, previous := rp.observeConsumers(selected), configs[i].ObserveBatch
		configs[i].ObserveBatch = func(ctx context.Context, batch finput.HistoricalBatch) error {
			if previous != nil {
				if err := previous(ctx, batch); err != nil {
					return err
				}
			}
			return observer(ctx, batch)
		}
	}
}

func (rp *sharedReplay) observeConsumers(selected []mixedConsumer) func(context.Context, finput.HistoricalBatch) error {
	return func(ctx context.Context, batch finput.HistoricalBatch) error {
		for _, consumer := range selected {
			consumer.task.Clock.SetTimeMS(batch.AtMS)
			if err := rp.observeQuotes(ctx, consumer, batch); err != nil {
				return err
			}
			if err := rp.observeFunding(ctx, consumer, batch); err != nil {
				return err
			}
			if err := feedConsumer(ctx, consumer, batch); err != nil {
				return err
			}
			if err := consumer.trader.FlushDerived(batch.AtMS, false); err != nil {
				return err
			}
			trd.TryFireBatches(consumer.trader.RuntimeDependencies(), consumer.task.Batch, batch.AtMS+1, false)
		}
		return nil
	}
}

// observeQuotes records the visible quotes of the batch for the consumer and its paper sink.
func (rp *sharedReplay) observeQuotes(ctx context.Context, consumer mixedConsumer, batch finput.HistoricalBatch) error {
	for _, row := range batch.Records {
		if row.Series.Source != consumer.base.Prices.Source || row.Series.TimeFrame != consumer.base.Prices.TimeFrame {
			continue
		}
		symbol := consumer.task.Symbols.BySID(row.Series.Sid)
		if symbol == nil {
			continue
		}
		price := fcore.Number(row.Series.Values, consumer.base.Prices.Field)
		if price.Validity == fcore.Valid && price.Value > 0 {
			bid, ask := price.Value, price.Value
			b, a := fcore.Number(row.Series.Values, "bid"), fcore.Number(row.Series.Values, "ask")
			if b.Validity == fcore.Valid && a.Validity == fcore.Valid && b.Value > 0 && a.Value >= b.Value {
				bid, ask = b.Value, a.Value
			}
			consumer.quotes[symbol.Symbol] = ledger.VisibleQuote{Bid: dnum.NewFromFloat(bid), Ask: dnum.NewFromFloat(ask), AtMS: row.EventTime, ReceivedMS: batch.AtMS, ValidUntilMS: batch.AtMS + consumer.base.DecisionInterval + consumer.base.ExpiryMS, Bar: row.EventTime / consumer.base.DecisionInterval}
			if sink := rp.accounts[consumer.account].paperSink; sink != nil {
				if err := sink.ObserveQuote(ctx, row.Series.Sid, backtest.Quote{Price: price.Value, Bid: bid, Ask: ask, AtMS: row.EventTime, AvailableAt: batch.AtMS}, batch.AtMS); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

// observeFunding settles the required funding stream of the batch on the consumer's paper sink.
func (rp *sharedReplay) observeFunding(ctx context.Context, consumer mixedConsumer, batch finput.HistoricalBatch) error {
	sink := rp.accounts[consumer.account].paperSink
	if sink == nil || consumer.base.Manifest.Costs.FundingPolicy != "required-stream" {
		return nil
	}
	for _, row := range batch.Records {
		if row.Series.IsWarmUp || row.Series.Source != consumer.base.FundingSource {
			continue
		}
		rate := fcore.Number(row.Series.Values, "rate")
		if rate.Validity != fcore.Valid {
			return errors.New("mixed replay: invalid TS funding rate")
		}
		settlement := backtest.Funding{ID: fmt.Sprintf("%s:%d:%d", row.Series.Source, row.Series.Sid, row.EventTime), SID: row.Series.Sid, AtMS: row.EventTime, AvailableAt: row.AvailableAt, Rate: rate.Value}
		if err := sink.ObserveFunding(ctx, settlement, batch.AtMS); err != nil {
			return err
		}
	}
	return nil
}

// feedConsumer feeds the batch's DataSeries (Values map[string]any kept intact) to the consumer's order manager and trader.
func feedConsumer(ctx context.Context, consumer mixedConsumer, batch finput.HistoricalBatch) error {
	for _, row := range batch.Records {
		if err := ctx.Err(); err != nil {
			return err
		}
		if consumer.task.Symbols.BySID(row.Series.Sid) == nil {
			continue
		}
		series := row.Series
		if !series.IsWarmUp && series.Source == consumer.base.Prices.Source && series.TimeFrame == consumer.base.Prices.TimeFrame {
			if err := biz.GetOdMgr(consumer.task.Trading, consumer.trader.RuntimeDependencies().DefaultAccount).UpdateByDataSeries(nil, &series); err != nil {
				return err
			}
		}
		if err := consumer.trader.FeedDataSeries(&series); err != nil {
			return err
		}
	}
	return nil
}

// run creates the factor replay runtime, installs the configs and runs it.
func (rp *sharedReplay) run(writer io.Writer) ([]runner.Result, error) {
	configs := rp.configs
	task, err := rp.p.NewRuntime(runtimepkg.Options{Context: rp.ctx, Mode: core.RunModeBackTest, NetDisable: true})
	if err != nil {
		return nil, err
	}
	rp.closers = append(rp.closers, func() error { task.Shutdown(); return nil })
	outputs := make([]runner.Output, len(configs))
	writer = &synchronizedWriter{writer: writer}
	for i := range configs {
		outputs[i] = &runner.JSONOutput{Writer: writer, SIDs: configs[i].Snapshot.Universe.Evaluation, NoPanel: configs[i].Panel == "none", StrategyID: configs[i].StrategyID}
		if configs[i].ComputationContext.DataNamespace == "" {
			configs[i].ComputationContext.DataNamespace = "mixed-replay"
		}
		configs[i].ComputationContext.ClockDomain = task.ID
		configs[i].ComputationContext.SamplingIdentity = "publication-replay"
	}
	if err := task.InstallFactorReplay(configs, rp.sinks, outputs); err != nil {
		return nil, err
	}
	return task.FactorState.Run(rp.ctx)
}

// finalize archives the factor accounts, TS orders and the TS-only account results.
func (rp *sharedReplay) finalize(results []runner.Result) ([]runner.Result, error) {
	ctx := rp.ctx
	if err := archiveFactorAccounts(ctx, rp.configs, rp.sinks); err != nil {
		return results, err
	}
	for _, consumer := range rp.consumers {
		if consumer.base.ArtifactPath != "" {
			path := filepath.Join(filepath.Dir(consumer.base.ArtifactPath), "ts-"+url.PathEscape(consumer.account))
			if err := saveMixedOrders(consumer.task, consumer.account, path); err != nil {
				return results, err
			}
		}
	}
	for _, account := range rp.accountNames {
		owner := rp.accounts[account]
		if owner.seededStrategy == "" {
			continue
		}
		result, err := rp.tsAccountResult(owner, account)
		if err != nil {
			return results, err
		}
		results = append(results, result)
	}
	noteAdviceNotApplied(results, rp.snapshot.View())
	return results, nil
}

// noteAdviceNotApplied says in every result that the shadow and paper modes of ai_advice do nothing in a backtest.
func noteAdviceNotApplied(results []runner.Result, cfg *config.Config) {
	mode := cfg.AdviceMode()
	if mode == config.AdviceOff {
		return
	}
	issue := research.Issue{Severity: research.IssueWarning, Code: "ADVICE_NOT_APPLIED", Path: "ai_advice.mode",
		Message: fmt.Sprintf("ai_advice mode %s does not act in a backtest: no AI took part in this result", mode)}
	for i := range results {
		results[i].Issues = append(results[i].Issues, issue)
	}
}

func (rp *sharedReplay) tsAccountResult(owner replayAccount, account string) (runner.Result, error) {
	ctx := rp.ctx
	borrow, err := rp.p.BorrowAccount(owner.key, owner.opts)
	if err != nil {
		return runner.Result{}, err
	}
	snapshot, err := borrow.Snapshot(ctx)
	if err == nil && owner.base.ArtifactPath != "" {
		path, pathErr := filepath.Abs(filepath.Join(filepath.Dir(owner.base.ArtifactPath), "account-"+url.PathEscape(account)))
		if pathErr != nil {
			err = pathErr
		} else {
			_, err = borrow.ArchiveCommittedEvents(ctx, path, 0, 512)
		}
	}
	borrow.Release()
	if err != nil {
		return runner.Result{}, err
	}
	// This account result records simulation assumptions, without claiming
	// a factor definition, research labels or factor snapshot lineage.
	manifest := research.ManifestSpec{Currency: owner.base.Manifest.Currency, Costs: owner.base.Manifest.Costs, CodeRevision: core.Version, ExecutionMode: string(runner.Events),
		LatencyAssumption: fmt.Sprintf("shared paper execution; next visible quote after intent; price=%s/%s/%s; quote TTL=%dms; intent TTL=%dms", owner.base.Prices.Source, owner.base.Prices.TimeFrame, owner.base.Prices.Field, owner.base.DecisionInterval+owner.base.ExpiryMS, owner.base.ExpiryMS)}
	return runner.Result{Engine: "time_series", AccountID: account, Account: &snapshot, Manifest: manifest}, nil
}
