package trader

import (
	"testing"
	"time"

	acct "github.com/banbox/banbot/biz/account"
	"github.com/banbox/banbot/strat/engine"

	rollspkg "github.com/banbox/banbot/biz/rolls"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/market/calendar"
	"github.com/banbox/banbot/market/rule"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"go.uber.org/zap"
)

// A strategy on a continuous China futures instrument (ag888) through the real data path: the roll table stitches
// ag2404 and ag2405, the strategy signals on the continuous series while every order, fill and fee lives on the
// actual contract at raw prices. The roll of 2024-03-07 takes effect at the night session of the evening before
// (21:00 of 03-06, which belongs to trading day 03-07).
func scnContinuous(t *testing.T, rollPolicy string) (*scnEnv, *scnFeed, []*orm.Instrument) {
	return scnContinuousOn(t, rollPolicy, 0)
}

// scnContinuousOn runs the strategy on the instrument with index traded: 0 the continuous one, 1 ag2404 itself.
func scnContinuousOn(t *testing.T, rollPolicy string, traded int) (*scnEnv, *scnFeed, []*orm.Instrument) {
	cal := scnTemplateCalendar(t, "Asia/Shanghai",
		calendar.Template{Kind: calendar.KindNight, Start: 21 * 60, End: 23 * 60},
		calendar.Template{Kind: calendar.KindRegular, Start: 9 * 60, End: 10*60 + 15},
		calendar.Template{Kind: calendar.KindRegular, Start: 10*60 + 30, End: 11*60 + 30},
		calendar.Template{Kind: calendar.KindRegular, Start: 13*60 + 30, End: 15 * 60})
	mk := func(sym string, combined bool, expiry int64) *orm.Instrument {
		return &orm.Instrument{Symbol: sym, Asset: banexg.AssetFuture, Kind: orm.KindFuture, Product: "ag", Base: "ag", Quote: "CNY",
			Settle: "CNY", Multiplier: 10, Tick: 1, Lot: 1, MinQty: 1, MarginRate: 0.1, CalendarID: "SHFE", TZ: "Asia/Shanghai",
			Combined: combined, Expiry: expiry, Rules: orm.InsRules{QtyStep: 1, Cover: "close_today"},
			Fees: orm.InsFees{Source: rule.SourceAccount, Items: []rule.SpecFee{
				{Type: rule.FeeCommission, Basis: "contract", Rate: 3, CloseToday: rule.RateOf(6)}}}}
	}
	exp := func(day string) int64 {
		loc, _ := time.LoadLocation("Asia/Shanghai")
		ts, err := time.ParseInLocation("2006-01-02 15:04", day+" 15:00", loc)
		if err != nil {
			t.Fatal(err)
		}
		return ts.UnixMilli()
	}
	inss := []*orm.Instrument{mk("ag888", true, 0), mk("ag2404", false, exp("2024-04-15")), mk("ag2405", false, exp("2024-05-15"))}
	env := newScenario(t, scnSetup{
		Instruments: inss, Traded: []int{traded},
		Calendars: map[string]*calendar.Calendar{"SHFE": cal},
		TZ:        "Asia/Shanghai", TF: "1h", Market: banexg.MarketLinear, Base: "CNY", Wallet: map[string]float64{"CNY": 1_000_000},
	})
	if rollPolicy != "" {
		for _, job := range env.deps.Strategies.CollectJobs() {
			job.Strat.Policy.Roll = rollPolicy
		}
	}
	rollMS := env.ms("2024-03-06 21:00")
	line := orm.NewFactorLine(inss[traded].ID, []orm.AdjPoint{
		{StartMS: env.ms("2024-03-01 00:00"), Factor: 1, Share: 1, SubID: inss[1].ID, Ins: inss[1]},
		// decided on the 03-06 day close: ag2404 5000, ag2405 5100
		{StartMS: rollMS, Factor: 5000.0 / 5100.0, Share: 1, SubID: inss[2].ID, Ins: inss[2]},
	})
	history := []scnBar{{At: "2024-03-04 13:00", C: 4990}, {At: "2024-03-04 14:00", C: 4995}}
	feed := env.attachFeeder(traded, line, core.AdjFront, nil, history, nil)
	feed.warm("2024-03-05 09:00", 2)
	return env, feed, inss
}

func rollJob(env *scnEnv) *strat.StratJob { return env.deps.Strategies.CollectJobs()[0] }

func TestScenarioContinuousAutoRollAtNightSession(t *testing.T) {
	env, feed, inss := scnContinuous(t, "")
	cont, a, b := inss[0], inss[1], inss[2]
	bar := func(at string, c float64) scnBar { return scnBar{At: at, C: c} }
	// the strategy signals on the continuous instrument: 2 lots with a stop-loss
	feed.feedWith(bar("2024-03-05 09:00", 5000), func(e *scnEnv) {
		job := rollJob(e)
		if m := job.Facts().Mapped(); m == nil || m.Symbol != "ag2404" {
			t.Fatalf("mapped contract before the roll: %v", m)
		}
		if err := engine.Of(job).SubmitEnter(&strat.EnterReq{Tag: "long", Amount: 2, StopLoss: 4900}); err != nil {
			t.Fatalf("open: %v", err.Short())
		}
	})
	feed.feed(bar("2024-03-05 10:00", 5000))
	od := env.oneOpen()
	if od.Sid != int64(a.ID) || od.Symbol != "ag2404" || od.SignalSid() != cont.ID || od.SignalSymbol() != "ag888" {
		t.Fatalf("the order must live on the contract: sid=%d sym=%s signal=%d/%s", od.Sid, od.Symbol, od.SignalSid(), od.SignalSymbol())
	}
	scnExact(t, "filled", od.Enter.Filled, 2)
	scnExact(t, "entry price", od.Enter.Average, 5000)
	scnFees(t, "open fees", od.Ledger().EnterFees, "CNY", 6, 0, 0, 0, 0)
	for _, at := range []string{"2024-03-05 13:00", "2024-03-05 14:00", "2024-03-06 09:00", "2024-03-06 13:00", "2024-03-06 14:00"} {
		feed.feed(bar(at, 5000))
	}
	// the first bar of the night session of 03-06 comes from ag2405 at 5100: the roll
	// ag2404 still trades at the roll bar: its stored raw bar opens at 5002
	newRollRawStore(env).add(a, scnBar{At: "2024-03-06 21:00", O: 5002, H: 5010, L: 4995, C: 5005})
	feed.feed(bar("2024-03-06 21:00", 5100))
	if od.Status != ormo.InOutStatusFullExit || od.ExitTag != core.ExitTagRoll {
		t.Fatalf("old leg: status=%d tag=%q", od.Status, od.ExitTag)
	}
	scnExact(t, "old leg exit price (raw ag2404 open at the roll bar)", od.Exit.Average, 5002)
	scnFees(t, "old leg close fees", od.Ledger().ExitFees, "CNY", 6, 0, 0, 0, 0)
	if legs := od.Ledger().Legs; len(legs) != 2 || legs[1].Offset != "close_yesterday" {
		t.Errorf("old leg offsets: %+v", legs)
	}
	open := env.OpenOrders()
	if len(open) != 1 {
		t.Fatalf("open orders after the roll: %d", len(open))
	}
	nw := open[0]
	// the new leg was placed at the start of the roll bar and filled at that bar's open: no flat bar between the
	// legs (TestScenarioRollOldLegAtRawBarAndNewLegSameBar pins the exposure)
	if nw.Sid != int64(b.ID) || nw.Symbol != "ag2405" || nw.SignalSid() != cont.ID || nw.EnterTag != "long" || nw.Short {
		t.Fatalf("new leg: sid=%d sym=%s signal=%d tag=%q short=%v", nw.Sid, nw.Symbol, nw.SignalSid(), nw.EnterTag, nw.Short)
	}
	scnExact(t, "new leg quantity", nw.Enter.Filled, 2)
	scnExact(t, "new leg price (raw ag2405 open of the roll bar)", nw.Enter.Average, 5100)
	scnFees(t, "new leg open fees", nw.Ledger().EnterFees, "CNY", 6, 0, 0, 0, 0)
	if sl := nw.GetStopLoss(); sl == nil || scnAbs(sl.Price-4900*1.02) > 1e-6 {
		t.Errorf("stop-loss of the new leg: %+v want %v", sl, 4900*1.02)
	}
	if m := rollJob(env).Facts().Mapped(); m == nil || m.Symbol != "ag2405" {
		t.Errorf("mapped contract after the roll: %v", m)
	}
	var rolls int
	for _, ev := range env.events {
		if ev.Kind == strat.EvtContractRoll {
			rolls++
		}
	}
	if rolls != 1 {
		t.Errorf("EvtContractRoll delivered %d times", rolls)
	}
	exp := env.Ledger().Exposure(b.ID)
	scnExact(t, "ag2405 exposure", exp.LongToday+exp.LongYesterday, 2)
	exp = env.Ledger().Exposure(a.ID)
	scnExact(t, "ag2404 exposure", exp.LongToday+exp.LongYesterday, 0)
}

func scnAbs(v float64) float64 {
	if v < 0 {
		return -v
	}
	return v
}

// rollSetup runs the common prefix of the roll tests: 2 lots long on ag2404 through the continuous instrument,
// up to the last bar before the roll.
func rollSetup(t *testing.T, policy string) (*scnEnv, *scnFeed, []*orm.Instrument, *ormo.InOutOrder) {
	env, feed, inss := scnContinuous(t, policy)
	bar := func(at string, c float64) scnBar { return scnBar{At: at, C: c} }
	feed.feedWith(bar("2024-03-05 09:00", 5000), func(e *scnEnv) {
		if err := engine.Of(rollJob(e)).SubmitEnter(&strat.EnterReq{Tag: "long", Amount: 2}); err != nil {
			t.Fatalf("open: %v", err.Short())
		}
	})
	feed.feed(bar("2024-03-05 10:00", 5000))
	od := env.oneOpen()
	for _, at := range []string{"2024-03-05 13:00", "2024-03-06 09:00", "2024-03-06 14:00"} {
		feed.feed(bar(at, 5000))
	}
	return env, feed, inss, od
}

func countEvents(env *scnEnv, kind strat.EventKind) int {
	n := 0
	for _, ev := range env.events {
		if ev.Kind == kind {
			n++
		}
	}
	return n
}

func TestScenarioContinuousCloseOnlyAndManualPolicies(t *testing.T) {
	// close_only: the old leg is closed, nothing is opened in the new contract
	env, feed, _, od := rollSetup(t, "close_only")
	feed.feed(scnBar{At: "2024-03-06 21:00", C: 5100})
	feed.feed(scnBar{At: "2024-03-06 22:00", C: 5100})
	if od.Status != ormo.InOutStatusFullExit || od.ExitTag != core.ExitTagRoll {
		t.Fatalf("close_only old leg: status=%d tag=%q", od.Status, od.ExitTag)
	}
	if n := len(env.OpenOrders()); n != 0 {
		t.Fatalf("close_only opened %d orders in the new contract", n)
	}
	if countEvents(env, strat.EvtContractRoll) != 1 {
		t.Fatalf("EvtContractRoll must still be delivered")
	}

	// manual: the framework touches nothing; the strategy closes its own position, which still lives on ag2404
	env, feed, _, od = rollSetup(t, "manual")
	feed.feed(scnBar{At: "2024-03-06 21:00", C: 5100})
	if od.Status >= ormo.InOutStatusFullExit || od.Symbol != "ag2404" {
		t.Fatalf("manual policy must leave the position: status=%d", od.Status)
	}
	if m := rollJob(env).Facts().Mapped(); m == nil || m.Symbol != "ag2405" {
		t.Fatalf("mapped after roll: %v", m)
	}
	feed.feedWith(scnBar{At: "2024-03-06 22:00", C: 5100}, func(e *scnEnv) {
		if err := engine.Of(rollJob(e)).SubmitExit(&strat.ExitReq{Tag: "mine"}); err != nil {
			t.Fatalf("close: %v", err.Short())
		}
	})
	feed.feed(scnBar{At: "2024-03-07 09:00", C: 5100})
	if od.Status != ormo.InOutStatusFullExit || od.ExitTag != "mine" {
		t.Fatalf("manual close of the old contract: status=%d tag=%q", od.Status, od.ExitTag)
	}
}

// The new leg is refused by the admission of the new contract: the old leg stays closed, the strategy gets the
// rejection with the entry tag of the position.
func TestScenarioContinuousRollNewLegRejected(t *testing.T) {
	env, feed, inss, od := rollSetup(t, "auto")
	b := env.deps.Symbols.BySID(inss[2].ID)
	b.MinQty = 5 // ag2405 trades in lots of at least 5: the position of 2 lots cannot be re-opened
	feed.feed(scnBar{At: "2024-03-06 21:00", C: 5100})
	feed.feed(scnBar{At: "2024-03-06 22:00", C: 5100})
	if od.Status != ormo.InOutStatusFullExit {
		t.Fatalf("the old leg is closed first: status=%d", od.Status)
	}
	if n := len(env.OpenOrders()); n != 0 {
		t.Fatalf("a refused new leg left %d open orders", n)
	}
	var got *strat.Rejection
	for _, ev := range env.events {
		if ev.Kind == strat.EvtOrderRejected && ev.Reject != nil && ev.Reject.Tag == "long" {
			got = ev.Reject
		}
	}
	if got == nil {
		t.Fatalf("no EvtOrderRejected for the new leg; events: %d", len(env.events))
	}
}

// A position in a dated contract still open at the last trading day before expiry is closed by the safety net.
func TestScenarioExpiryGuardClosesBeforeExpiry(t *testing.T) {
	env, feed, _ := scnContinuousOn(t, "", 1)
	bar := func(at string, c float64) scnBar { return scnBar{At: at, C: c} }
	feed.feedWith(bar("2024-04-10 09:00", 5000), func(e *scnEnv) {
		if err := engine.Of(rollJob(e)).SubmitEnter(&strat.EnterReq{Tag: "hold", Amount: 1}); err != nil {
			t.Fatalf("open: %v", err.Short())
		}
	})
	feed.feed(bar("2024-04-10 10:00", 5000))
	od := env.oneOpen()
	feed.feed(bar("2024-04-11 09:00", 5010)) // two trading days left (04-12, 04-15)
	feed.feed(bar("2024-04-11 13:00", 5020))
	if od.Status >= ormo.InOutStatusFullExit {
		t.Fatalf("closed too early: tag=%q", od.ExitTag)
	}
	feed.feed(bar("2024-04-12 09:00", 5030)) // one trading day left: closed at the market
	if od.Status != ormo.InOutStatusFullExit || od.ExitTag != core.ExitTagExpiryGuard {
		t.Fatalf("expiry guard: status=%d tag=%q", od.Status, od.ExitTag)
	}
	scnExact(t, "exit price (the market of the bar that finds the position too close to expiry)", od.Exit.Average, 5030)
}

// fakeRollMgr records what the roll handler asks of an order manager. Back-test (SimBroker) and live / dry-run
// (SharedOrderMgr) call the same rollPositions with themselves as the manager, so what the handler asks of the
// manager is the whole contract between them.
type fakeRollMgr struct {
	acct.IOrderMgr
	exits   []*ormo.InOutOrder
	req     *strat.ExitReq
	process int
}

func (f *fakeRollMgr) ExitAndFill(ods []*ormo.InOutOrder, req *strat.ExitReq) *errs.Error {
	f.exits, f.req = append(f.exits, ods...), req
	return nil
}

func (f *fakeRollMgr) ProcessOrders(*strat.StratJob) ([]*ormo.InOutOrder, []*ormo.InOutOrder, *errs.Error) {
	f.process++
	return nil, nil, nil
}

func TestRollPositionsAskTheManagerForBothLegs(t *testing.T) {
	env, _, inss, od := rollSetup(t, "auto")
	evt := &orm.AdjEvent{Sid: inss[0].ID, Kind: orm.AdjEventRoll, PriceRatio: 1.02, PrevSubIns: inss[1], SubIns: inss[2]}
	job := rollJob(env)
	ours := func(j *strat.StratJob) bool { return j == job }

	fake := &fakeRollMgr{}
	rollspkg.RollPositions(env.deps.Strategies, func(*strat.StratJob) bool { return false }, fake, evt, zap.NewNop())
	if len(fake.exits) != 0 {
		t.Fatal("a job of another account was rolled")
	}
	rollspkg.RollPositions(env.deps.Strategies, ours, fake, evt, zap.NewNop())
	if len(fake.exits) != 1 || fake.exits[0] != od || fake.req.Tag != core.ExitTagRoll {
		t.Fatalf("old leg: %v req=%+v", fake.exits, fake.req)
	}
	// the new leg is held until the first bar of the new contract has priced it: nothing is placed yet
	if fake.process != 0 {
		t.Fatalf("the new leg was placed before the new contract had a price")
	}
	if !engine.Of(job).TakeRollEntries() || len(engine.Of(job).ExecutionSnapshot().Entrys) != 1 || engine.Of(job).ExecutionSnapshot().Entrys[0].Amount != 2 || engine.Of(job).ExecutionSnapshot().Entrys[0].Tag != "long" || !engine.Of(job).ExecutionSnapshot().Entrys[0].Rolled {
		t.Fatalf("held entry: %+v", engine.Of(job).ExecutionSnapshot().Entrys)
	}
	// a warm-up event moves nothing
	fake = &fakeRollMgr{}
	warm := *evt
	warm.Warmup = true
	rollspkg.RollPositions(env.deps.Strategies, ours, fake, &warm, zap.NewNop())
	if len(fake.exits) != 0 {
		t.Fatal("a warm-up roll closed a position")
	}
}
