package orders

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	exacct "github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banbot/strat/engine"
	"github.com/banbox/banbot/strat/refusal"
	"github.com/banbox/banexg/errs"
)

// The codes and the tag the recorder tells apart are the ones the order managers use.
func TestRefusalRecorderConstantsMatch(t *testing.T) {
	if ExitTagOCOCancel != refusal.OCOExitTag || exacct.RejectVenueUnknownDeadline != refusal.UnknownOutcome {
		t.Fatal(ExitTagOCOCancel, exacct.RejectVenueUnknownDeadline)
	}
}

// Recording refusals changes neither what the entry gate admits nor the reason it reports to its caller.
func TestRefusalRecordingChangesNoGateOutcome(t *testing.T) {
	policy := func(open, simul int) map[string]*config.RunPolicyConfig {
		return map[string]*config.RunPolicyConfig{"s": {MaxOpen: open, MaxSimulOpen: simul}}
	}
	for _, tc := range []struct {
		code     string
		cfg      runtimeOrderConfig
		openNum  int
		counts   map[string]int
		policies map[string]*config.RunPolicyConfig
		setup    func(*core.State)
		tag      string
	}{
		{code: refusal.MaxOpenOrders, cfg: runtimeOrderConfig{maxOpenOrders: 1}, openNum: 1},
		{code: refusal.MaxSimulOpen, cfg: runtimeOrderConfig{maxSimulOpen: 1}},
		{code: refusal.StrategyMaxOpen, counts: map[string]int{"s": 1}, policies: policy(1, 0)},
		{code: refusal.StrategyMaxSimulOpen, policies: policy(0, 1)},
		{code: refusal.EntryDisabled, setup: func(c *core.State) { c.SetNoEnterUntil("a", 1<<62) }},
		{code: refusal.PairBanned, setup: func(c *core.State) { c.SetPairBanUntil(1, 1<<62) }},
		{code: "", cfg: runtimeOrderConfig{maxOpenOrders: 1}, openNum: 1, tag: core.EnterTagUserOpen},
	} {
		run := func(record bool) (string, []engine.RefusalRecord) {
			clock := btime.NewClockState(false, nil)
			clock.SetTimeMS(1_700_000_000_000)
			state, coreState := engine.NewState(), core.NewStateWith(core.WithMode(core.ModeBacktest))
			if tc.setup != nil {
				tc.setup(coreState)
			}
			if record {
				state.EnableRefusalLog()
			}
			gate := &EntryGate{Account: "a", Clock: clock, RuntimeCore: coreState, RuntimeCfg: tc.cfg,
				WalletDeps: &biz.RuntimeDeps{Env: &rtenv.Env{}, Strategies: state}}
			tag := tc.tag
			if tag == "" {
				tag = "t"
			}
			var reqs []*strat.EnterReq
			n := 1
			if tc.code == refusal.MaxSimulOpen || tc.code == refusal.StrategyMaxSimulOpen {
				n = 2
			}
			for range n {
				reqs = append(reqs, &strat.EnterReq{StratName: "s", Tag: tag})
			}
			refused := ""
			allowed, reasons := gate.allowOrderEnterWithCounts(&orm.Instrument{ID: 1, Symbol: "BTC"}, "1m", reqs, tc.openNum,
				map[string]int{"s": tc.counts["s"]}, tc.policies, 1, func(_ *strat.EnterReq, reason string) { refused = reason })
			return fmt.Sprintf("allowed=%d reasons=%v refused=%q", len(allowed), reasons, refused), state.Refusals("a").Records
		}
		off, offRows := run(false)
		on, rows := run(true)
		if off != on || len(offRows) != 0 {
			t.Errorf("%s: off %s %v, on %s", tc.code, off, offRows, on)
		}
		if tc.code == "" {
			if len(rows) != 0 {
				t.Errorf("a manual entry was recorded: %v", rows)
			}
		} else if len(rows) != 1 || rows[0].Code != tc.code || rows[0].Pair != "BTC" || rows[0].Strategy != "s" {
			t.Errorf("%s: rows = %+v", tc.code, rows)
		}
	}
}

// An owner refusal is told to the strategy the same way with recording on; the account admission limit stays
// silent for the strategy and is listed all the same.
func TestRefusalRecordingChangesNoOwnerRefusalOutcome(t *testing.T) {
	for _, code := range []string{"risk_limit", exacct.RejectAdmissionLimit, exacct.RejectAccountNotReady, exacct.RejectEntryBeforeUnfreeze} {
		run := func(record, clock bool) (string, []engine.RefusalRecord) {
			m := hubProjectionTestManager(t)
			if record {
				m.Deps.Strategies.EnableRefusalLog()
			}
			if !clock {
				m.Deps.Env = &rtenv.Env{}
			}
			payload, err := json.Marshal(TimeSeriesEntryPayload{SID: 1, Request: strat.EnterReq{Tag: "sig", Amount: 1}})
			if err != nil {
				t.Fatal(err)
			}
			m.queueCommandDropLocked(&HubFrozenCommand{Pending: &exacct.PendingCommand{ID: "c1", Action: exacct.PendingCreate,
				Metadata: &exacct.TimeSeriesMetadata{OrderID: 5, StrategyName: "ts", Symbol: "BTC", TimeFrame: "1m", Payload: payload}}}, code)
			var drops []string
			for _, d := range m.Journal.EntryDrops {
				drops = append(drops, fmt.Sprintf("%s %v %v %v", d.ID, d.Order.Status, d.Order.ExitTag, d.Order.Info))
			}
			return fmt.Sprintf("drops=%v counts=%v", drops, m.Deps.Strategies.RejectCounts()), m.Deps.Strategies.Refusals("robot").Records
		}
		off, offRows := run(false, true)
		on, rows := run(true, true)
		if off != on || len(offRows) != 0 {
			t.Errorf("%s: off %s %v, on %s", code, off, offRows, on)
		}
		if len(rows) != 1 || rows[0].Code != code || rows[0].Pair != "BTC" || rows[0].Tag != "sig" {
			t.Errorf("%s: rows = %+v", code, rows)
		}
		// the strategy is told once; only the account limits are silent for it
		want := fmt.Sprintf("counts=map[%s:1]", code)
		if code == exacct.RejectAdmissionLimit {
			want = "drops=[] counts=map[]"
		}
		if !strings.Contains(on, want) || code != exacct.RejectAdmissionLimit && strings.Count(on, "drop/") != 1 {
			t.Errorf("%s: %s", code, on)
		}
		if code == exacct.RejectAdmissionLimit {
			run(true, false) // without a clock the record has no time and nothing panics
		}
	}
}

// An entry that fails before anything is sent, and the entries dropped behind a failed request, are listed; the
// error the caller gets is the same with recording on.
func TestEntryFailuresAreListedWithoutChangingThem(t *testing.T) {
	refused := errs.NewMsg(errs.CodeNotSupport, "market not traded")
	for _, tc := range []struct {
		symbol, code string
		refused      map[string]error
		orderType    int
	}{
		{"ETH", refusal.EntryFailed, nil, 0},  // undeclared: before the body hash
		{"BTC", refusal.EntryFailed, nil, 99}, // a later stage, still before the command is frozen
		{"BTC", refusal.InstrumentNotTraded, map[string]error{"BTC": refused}, 0},
	} {
		run := func(record bool) (string, []engine.RefusalRecord) {
			m := hubProjectionTestManager(t)
			if record {
				m.Deps.Strategies.EnableRefusalLog()
			}
			for symbol := range tc.refused {
				m.Config.Refused = map[string]error{symbol: refused}
			}
			id, err := m.enterLocked(&orm.Instrument{ID: 1, Symbol: tc.symbol}, "1m", &strat.EnterReq{StratName: "ts", Tag: "t", OrderType: tc.orderType}, nil, false)
			return fmt.Sprint(id, err), m.Deps.Strategies.Refusals("robot").Records
		}
		off, offRows := run(false)
		on, rows := run(true)
		if off != on || len(offRows) != 0 || len(rows) != 1 || rows[0].Code != tc.code || rows[0].Pair != tc.symbol || rows[0].Msg == "" {
			t.Errorf("%s: off %s %v, on %s %+v", tc.code, off, offRows, on, rows)
		}
	}

	m := hubProjectionTestManager(t)
	m.Deps.Strategies.EnableRefusalLog()
	job := &strat.StratJob{Strat: &strat.TradeStrat{Spec: strat.Spec{Name: "ts"}}, Ins: &orm.Instrument{ID: 1, Symbol: "BTC"}, TimeFrame: "1m"}
	m.salvageQueued(job, []*strat.EnterReq{{Tag: "queued"}, {Tag: core.EnterTagUserOpen}}, nil)
	rows := m.Deps.Strategies.Refusals("robot").Records
	if len(rows) != 1 || rows[0].Code != refusal.NotProcessed || rows[0].Tag != "queued" || rows[0].Strategy != "ts" || rows[0].Pair != "BTC" {
		t.Fatalf("salvaged = %+v", rows)
	}
}
