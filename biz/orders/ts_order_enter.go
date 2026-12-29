package orders

import (
	exacct "github.com/banbox/banbot/execution/account"

	"errors"
	"fmt"
	"hash/fnv"
	"slices"

	"github.com/banbox/banbot/execution/ledger"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg/errs"
	"go.uber.org/zap"
)

// hubEntry carries one entry request through the stages of enterLocked:
//
//	validate -> normalize -> admit -> size and build the command -> freeze, submit and record
//
// Nothing is journaled before the last stage, except the identity bookkeeping of a refused size (given back) and
// the drop outbox of a refused request.
type hubEntry struct {
	exs    *orm.Instrument
	tf     string
	req    *strat.EnterReq // as the strategy sent it
	source map[string]any
	relay  bool // a relayed remainder: repriced at the current quote, no default expiry

	name       string
	binding    biz.SharedStrategyBinding
	instrument ledger.Instrument
	hash, key  string
	defaults   runtimeOrderConfig
	req2       strat.EnterReq // normalized copy that is sent
	quote      ledger.VisibleQuote
	mid        dnum.Dec
	snapshot   ledger.AccountSnapshot
	state      tsAdmissionState // admission scratch state
	plan       *HubLotPlan
	nav        dnum.Dec

	commandID string
	epoch     uint64
	sequence  uint64
	orderID   int64
	lot       ledger.VirtualLotID
	command   exacct.PendingCommand
	dropped   bool // the refusal was already reported through a queued drop
}

func (m *TSOrderMgr) enterLocked(exs *orm.Instrument, tf string, req *strat.EnterReq, source map[string]any, relay bool) (int64, error) {
	e := &hubEntry{exs: exs, tf: tf, req: req, source: source, relay: relay}
	if id, replayed, err := m.validateEntryLocked(e); replayed || err != nil {
		// without a body hash the request was refused by the declarations or the route, not replayed
		if err != nil && e.hash == "" {
			m.noteEntryFailure(e.exs, e.tf, e.req, err)
		}
		return id, err
	}
	// the stages before the command is frozen: a failure here sends nothing
	for i, stage := range []func(*hubEntry) error{m.normalizeEntryLocked, m.admitEntryLocked, m.buildEntryLocked} {
		if err := stage(e); err != nil {
			if !e.dropped {
				m.noteEntryFailure(e.exs, e.tf, e.req, err)
			}
			if i < 2 { // only market and account data are read so far
				err = hubUnread{err}
			}
			return 0, err
		}
	}
	return m.submitEntryLocked(e)
}

// validateEntryLocked checks the request against this robot's declarations and replays a command ID it already
// froze: replayed is true when id/err are the answer.
func (m *TSOrderMgr) validateEntryLocked(e *hubEntry) (id int64, replayed bool, err error) {
	if m.lastError != nil {
		return 0, true, m.lastError
	}
	if e.name, e.binding, err = m.strategy(e.req.StratName); err != nil {
		return 0, true, err
	}
	// The order goes to the broker of the instrument's own market, and only when this account trades it.
	if err = m.RouteLocked(e.exs); err != nil {
		return 0, true, err
	}
	instrument, ok := m.Config.Bridge.Instruments[e.exs.Symbol]
	if !ok {
		if e.exs.Kind == orm.KindFuture && !e.exs.Combined && e.source[ormo.OdInfoSignalSymbol] != nil {
			return 0, true, errs.NewMsg(errs.CodeNotSupport, "contract %s of continuous instrument %v is not declared by this account: declare every contract of the product in the account's execution instruments", e.exs.Symbol, e.source[ormo.OdInfoSignalSymbol])
		}
		return 0, true, hubConfigError("biz: undeclared Hub symbol")
	}
	e.instrument = instrument
	if e.hash, err = commandBody(struct {
		Symbol, TF string
		Request    strat.EnterReq
		Source     map[string]any
	}{e.exs.Symbol, e.tf, *e.req, e.source}); err != nil {
		return 0, true, err
	}
	e.key = string(e.binding.ID) + "/entry/" + e.req.CommandID
	return m.replayedEntryLocked(e)
}

// replayedEntryLocked answers a command ID the journal already knows: frozen (its recorded answer) or retired
// (refused, never executed twice). replayed is false for a new command.
func (m *TSOrderMgr) replayedEntryLocked(e *hubEntry) (id int64, replayed bool, err error) {
	if e.req.CommandID != "" {
		if cmd := m.Journal.Commands[e.key]; cmd != nil {
			if cmd.Hash != e.hash {
				return 0, true, hubConfigError("biz: Hub command ID reused")
			}
			if !cmd.Done {
				cmd.requestID = e.req.CommandID
				err = m.submitLocked(cmd)
			}
			if cmd.Rejected {
				return 0, true, tsRefused("rejected_before")
			}
			if cmd.Done {
				m.resolveEntryLocked(e.req.CommandID, "")
			}
			return cmd.OrderID, true, err
		}
		if m.commandRetiredLocked(e.key) {
			return 0, true, ErrCommandRetired // executed before and dropped from the table: never executed again
		}
	}
	return 0, false, nil
}

// normalizeEntryLocked applies the account's order defaults to a copy of the request and prices it.
func (m *TSOrderMgr) normalizeEntryLocked(e *hubEntry) error {
	e.req2 = *e.req
	e.req2.StratName = e.name
	req := &e.req2
	e.defaults = MakeRuntimeOrderConfig(m.Deps, m.Deps.DefaultAccount)
	// Rejected in dry_run as in live: the owner trades one account leverage.
	gate := EntryGate{RuntimeCfg: e.defaults}
	if req.Leverage != 0 && req.Leverage != gate.accountLeverage() && !m.committer().capabilities().LeverageChange {
		return hubConfigError("biz: Hub leverage changes are unsupported")
	}
	if req.Leverage == 0 {
		req.Leverage = gate.accountLeverage()
	}
	// A stop entry (trigger, no limit) keeps the empty type like SimBroker's
	// request: a default limit near the market would turn it into a stop-limit
	// whose limit can no longer fill after the trigger.
	defaultStyle := req.OrderType == core.OrderTypeEmpty && e.defaults.orderType != "" && !(req.Stop > 0 && req.Limit == 0)
	if defaultStyle {
		req.OrderType = slices.Index(core.OrderTypeEnums, e.defaults.orderType)
	}
	if req.OrderType < core.OrderTypeEmpty || req.OrderType > core.OrderTypeLimitMaker {
		return hubConfigError("biz: unsupported Hub order type")
	}
	var err error
	if e.quote, err = m.Config.Client.VisibleQuote(m.Ctx, m.Config.Account, e.instrument.ID); err != nil {
		return err
	}
	if e.quote.Fallback {
		// a ticker price serves protections and exits only
		return fmt.Errorf("%w: only a ticker price while the depth snapshot fails", exacct.ErrAccountQuoteNotVisible)
	}
	e.mid = e.quote.Bid.Add(e.quote.Ask).Div(dnum.NewFromInt(2))
	// An omitted limit is the passive side of the quote or, for a configured default style, the configured
	// volume price. A relayed limit is repriced at the passive side of the current quote.
	if core.IsLimitOrder(req.OrderType) && (e.relay && (req.Stop == 0 || req.Limit == 0) || defaultStyle && req.Limit == 0) {
		price := e.quote.Bid
		if req.Short {
			price = e.quote.Ask
		}
		if !e.relay && m.Config.Bridge.DefaultLimitPrice != nil {
			side := ledger.Buy
			if req.Short {
				side = ledger.Sell
			}
			value, err := m.Config.Bridge.DefaultLimitPrice(m.Ctx, e.instrument.ID, side, e.defaults.limitVolSecs)
			if err != nil {
				return err
			}
			if value <= 0 {
				return errors.New("biz: execution default limit price unavailable")
			}
			price = dnum.NewFromFloat(value)
		}
		req.Limit = price.InexactFloat64()
	}
	if !e.relay && req.Limit > 0 && req.StopBars == 0 {
		req.StopBars = e.defaults.stopEnterBars
	}
	roundEntryLimits(req, e.instrument.PriceTick)
	return nil
}

// admitEntryLocked runs the account/strategy/job admission against the owner's book, plans the take-profit ladder
// and OCO group, and values the strategy for sizing.
func (m *TSOrderMgr) admitEntryLocked(e *hubEntry) error {
	var err error
	if e.snapshot, err = m.Config.Client.Snapshot(m.Ctx, m.Config.Account); err != nil {
		return err
	}
	definitions, err := m.Config.Client.PendingOrders(m.Ctx, m.Config.Account)
	if err != nil {
		return err
	}
	e.state = tsAdmissionState{Orders: map[string]*tsAdmissionOrder{}, Admission: m.Journal.Admission}
	names := map[ledger.StrategyID]string{}
	for n, b := range m.Config.Bridge.Strategies {
		names[b.ID] = n
	}
	for _, p := range definitions {
		if n := names[p.Order.Strategy]; n != "" {
			e.state.Orders[hubLotKey(p.Order.Strategy, p.Order.Lot)] = &tsAdmissionOrder{PendingOrder: p.Order, StrategyName: n}
		}
	}
	if _, active, _ := timeSeriesLossStop(m.Deps); active {
		status, err := m.Config.Client.LossStopStatus(m.Ctx, m.Config.Account)
		if err != nil {
			return err
		}
		if err = applyLossStopPause(m.Deps, status); err != nil {
			return err
		}
	}
	// the job that owns the order: the continuous instrument that signalled it, else the instrument itself
	policySymbol := e.exs.Symbol
	if sym, _ := e.source[ormo.OdInfoSignalSymbol].(string); sym != "" {
		policySymbol = sym
	}
	allowed, err := admitTimeSeriesEntry(m.Deps, timeSeriesJobPolicies(m.Jobs, policySymbol, e.tf), &e.state, e.snapshot, e.exs, e.tf, &e.req2)
	if err != nil {
		return err
	}
	if !allowed {
		return tsRefused(e.state.Refused)
	}
	// Ladder / OCO are orchestrated by the robot from the first rung and the
	// group id; a request that cannot be expressed is refused, never dropped.
	if e.plan, err = newHubLotPlan(&e.req2, e.mid.InexactFloat64()); err != nil {
		e.dropped = true // recorded by the drop below
		rejected := hubRejectLadderPlan(m, e.name, e.exs.Symbol, e.req.Tag, err)
		if saveErr := m.queueRequestDropLocked(e.name, e.exs.Symbol, e.tf, int32(e.exs.ID), &e.req2, 0, hubDropLadder, "entry rejected: take-profit ladder / OCO group cannot be expressed on the Hub path: "+err.Error()); saveErr != nil {
			return saveErr
		}
		return rejected
	}
	e.nav = e.snapshot.SyntheticStrategyCash[e.binding.ID]
	for _, lot := range e.snapshot.Lots {
		if lot.Strategy == e.binding.ID && lot.SignedSteps != 0 {
			mark, err := m.Config.Client.VisibleQuote(m.Ctx, m.Config.Account, lot.Instrument.ID)
			if err != nil {
				return err
			}
			e.nav = e.nav.Add(lot.EquityValue(mark.Bid.Add(mark.Ask).Div(dnum.NewFromInt(2))))
		}
	}
	return nil
}

// hubFacadeOrderID is the next order ID of a live journal: a four-digit prefix of the journal's session followed
// by its own order number (e.g. 4821000017). Short enough to read and type, exact in JSON consumers that read
// numbers as float64, above every database order ID, never reused within a journal; the prefix keeps the IDs of
// robots sharing an account apart.
func hubFacadeOrderID(journal *HubOrderJournal) int64 {
	sum := fnv.New32a()
	sum.Write([]byte(journal.Session))
	journal.OrderSeq++
	return (1000+int64(sum.Sum32()%9000))*1_000_000 + journal.OrderSeq
}

// buildEntryLocked allocates the command identity, sizes the order and builds the owner command. An order below
// the tradable minimum is dropped here, with its identity given back, before anything is frozen or sent.
func (m *TSOrderMgr) buildEntryLocked(e *hubEntry) error {
	var err error
	if e.commandID, e.epoch, e.sequence, err = m.nextLocked(e.binding.ID); err != nil {
		return err
	}
	if e.req2.CommandID == "" {
		e.req2.CommandID = e.commandID
		e.key = string(e.binding.ID) + "/entry/" + e.commandID
	}
	e.orderID = m.committer().facadeOrderID(&m.Journal)
	e.lot = ledger.VirtualLotID("ts/" + m.Journal.Session + "/" + fmt.Sprint(m.Journal.Serial))
	c := IntentBridgeContext{Account: m.Config.Account, Strategy: e.binding.ID, StrategyName: e.name, Lot: e.lot, Intent: ledger.VirtualIntentID(e.commandID), Instrument: e.instrument.ID, Valuation: e.instrument.Valuation, QuantityStep: e.instrument.QuantityStep, ContractSize: e.instrument.ContractSize, ReferencePrice: e.mid, StrategyNAV: e.nav, StakeNAVFraction: e.binding.StakeNAVFraction, MaxNotional: e.binding.MaxNotional, NowMS: m.Deps.Clock.TimeMS()}
	info := map[string]any{}
	for k, v := range e.req.Infos {
		info[k] = v
	}
	for k, v := range e.source {
		info[k] = v
	}
	e.command, err = BridgeTimeSeriesEntryCommand(c, e.exs, e.tf, e.orderID, &e.req2, m.Config.Bridge.OrderPolicy, info)
	if err == nil && e.command.Create != nil {
		// The owner refuses an order below the venue minimum, and a refused
		// frozen command stops this robot. Size is a property of the request,
		// not of the account, so it is checked here before anything is frozen.
		steps := e.command.Create.QuantitySteps
		if steps < e.instrument.MinSteps || e.instrument.BelowMinNotional(steps, c.sizingPrice(&e.req2)) {
			err = errEntrySizeRejected
		}
	}
	if errors.Is(err, errEntrySizeRejected) {
		// Nothing was frozen or sent: give the unused command identity back.
		m.Journal.Writers[e.binding.ID].Sequence--
		m.Journal.Serial--
		m.stamp.publish(m.Journal.Serial, m.Journal.Cursor)
		m.Deps.Logger().Warn("entry rejected: size below the tradable minimum or above the strategy allowance",
			zap.String("strategy", e.name), zap.String("symbol", e.exs.Symbol), zap.String("tag", e.req.Tag),
			zap.String("reference_price", c.ReferencePrice.String()), zap.String("min_notional", e.instrument.MinNotional.String()), zap.Int64("min_steps", e.instrument.MinSteps))
		if saveErr := m.queueRequestDropLocked(e.name, e.exs.Symbol, e.tf, int32(e.exs.ID), &e.req2, e.orderID, hubDropSize, "entry rejected: size below the tradable minimum or above the strategy allowance"); saveErr != nil {
			return saveErr
		}
		return tsRefused(hubDropSize)
	}
	if err != nil {
		return err
	}
	e.command.StrategyEpoch, e.command.StrategySequence = e.epoch, e.sequence
	// read before the command was built: the owner refuses it if a risk freeze is lifted from here on
	e.command.RiskLifts = e.snapshot.RiskLifts
	return nil
}

// submitEntryLocked freezes the command in the journal (persist before send), then hands it to the sender.
func (m *TSOrderMgr) submitEntryLocked(e *hubEntry) (int64, error) {
	frozen := &HubFrozenCommand{Hash: e.hash, Pending: &e.command, OrderID: e.orderID, requestID: e.req2.CommandID}
	m.Journal.Commands[e.key] = frozen
	if e.plan != nil {
		if m.Journal.Plans == nil {
			m.Journal.Plans = map[string]*HubLotPlan{}
		}
		m.Journal.Plans[hubLotKey(e.binding.ID, e.lot)] = e.plan
	}
	previousAdmission := m.Journal.Admission
	m.Journal.Admission = e.state.Admission
	if err := m.saveLocked(); err != nil {
		return 0, err
	}
	frozen.prevAdmission = &previousAdmission
	err := m.submitLocked(frozen)
	if errors.Is(err, errTSEntryRejected) {
		// The owner refused the entry before committing anything: it must not
		// use up this bar's open-order capacity.
		m.Journal.Admission = previousAdmission
		if saveErr := m.saveLocked(); saveErr != nil {
			return 0, saveErr
		}
	}
	if entry := e.req.AdviceEntryID(); entry != "" && err == nil {
		m.Deps.Strategies.NoteAdviceOrder(entry, e.orderID, timeSeriesArchiveKey(m.Config.Account, e.binding.ID, e.lot))
	}
	return e.orderID, err
}
