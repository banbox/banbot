package engine

import (
	"fmt"
	"strings"
	"testing"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banbot/strat/refusal"
	"github.com/banbox/banexg"
)

type refusingBridge struct{ passBridge }

func (refusingBridge) ProbeEntry(strat.EntryProbe) strat.EntryVerdict {
	return strat.EntryVerdict{Reason: "below_lot"}
}

// openOutcome is everything OpenOrder tells the strategy and the engine about one request.
func openOutcome(t *testing.T, record bool, setup func(*strat.StratJob), req strat.EnterReq) (string, []refusal.Refusal) {
	t.Helper()
	job, events := sizingJob(t, banexg.MarketLinear)
	state := jobStateOf(job)
	setup(job)
	if record {
		state.EnableRefusalLog()
	}
	err := Of(job).SubmitEnter(&req)
	Of(job).Eng().FlushEvents()
	var evts []string
	for _, e := range *events {
		evts = append(evts, fmt.Sprintf("%v %+v", e.Kind, *e.Reject))
	}
	short := ""
	if err != nil {
		short = err.Short()
	}
	var rows []refusal.Refusal
	for _, r := range state.Refusals(job.Account).Records {
		rows = append(rows, r.Refusal)
	}
	return fmt.Sprintf("err=%q refusal=%q events=%v counts=%v pending=%d", short, Of(job).Eng().Refusal(&req), evts,
		state.RejectCounts(), Of(job).PendingEntryCount()), rows
}

// Recording refusals changes nothing OpenOrder decides or reports, and records what was refused.
func TestRefusalRecordingChangesNoOpenOrderOutcome(t *testing.T) {
	rule := func(job *strat.StratJob) { jobStateOf(job).BindAccountBridge(refusingBridge{}) }
	disabled := func(job *strat.StratJob) { Of(job).SetOpenLimits(-1, 0) }
	plain := func(*strat.StratJob) {}
	for _, tc := range []struct {
		name  string
		setup func(*strat.StratJob)
		req   strat.EnterReq
		code  string
	}{
		{"rule refusal", rule, strat.EnterReq{Tag: "t", LegalCost: 500}, "below_lot"},
		{"open disabled", disabled, strat.EnterReq{Tag: "t", LegalCost: 500}, refusal.OpenDisabled},
		{"invalid request", plain, strat.EnterReq{Tag: "t", LegalCost: 500, RiskRate: 2}, refusal.InvalidRequest},
		{"accepted", plain, strat.EnterReq{Tag: "t", LegalCost: 500}, ""},
		{"manual", rule, strat.EnterReq{Tag: core.EnterTagUserOpen, LegalCost: 500}, ""},
		{"manual, open disabled", disabled, strat.EnterReq{Tag: core.EnterTagUserOpen, LegalCost: 500}, ""},
		{"manual, invalid", plain, strat.EnterReq{Tag: core.EnterTagUserOpen, LegalCost: 500, RiskRate: 2}, ""},
	} {
		off, offRows := openOutcome(t, false, tc.setup, tc.req)
		on, rows := openOutcome(t, true, tc.setup, tc.req)
		if off != on {
			t.Errorf("%s: recording changed the outcome\noff %s\non  %s", tc.name, off, on)
		}
		if len(offRows) != 0 {
			t.Errorf("%s: recorded while off: %v", tc.name, offRows)
		}
		if tc.code == "" && len(rows) != 0 || tc.code != "" && (len(rows) != 1 || rows[0].Code != tc.code || rows[0].Tag != "t") {
			t.Errorf("%s: rows = %+v, want code %q", tc.name, rows, tc.code)
		}
	}
}

func refusedView(state *State, account string) []RefusalRecord {
	return state.Refusals(account).Records
}

// Only a definite refusal of an unfilled entry is listed: an unknown outcome, a filled order, the loser of an OCO
// pair, an exit and a manual opening are not.
func TestOrderRefusalsListOnlyDefiniteEntryRefusals(t *testing.T) {
	order := func(edit func(*ormo.InOutOrder)) *ormo.InOutOrder {
		od := &ormo.InOutOrder{IOrder: &ormo.IOrder{ID: 1, Symbol: "BTC", Strategy: "s", Timeframe: "1m", EnterTag: "t"}, Enter: &ormo.ExOrder{},
			Info: map[string]any{ormo.KeyStatusMsg: "advice record forged"}}
		if edit != nil {
			edit(od)
		}
		return od
	}
	for _, tc := range []struct {
		name  string
		code  string
		enter bool
		edit  func(*ormo.InOutOrder)
		rows  int
	}{
		{"refused", "risk_limit", true, nil, 1},
		{"unknown outcome", refusal.UnknownOutcome, true, nil, 0},
		{"filled", "risk_limit", true, func(od *ormo.InOutOrder) { od.Enter.Filled = 1 }, 0},
		{"oco loser", "risk_limit", true, func(od *ormo.InOutOrder) { od.ExitTag = refusal.OCOExitTag }, 0},
		{"exit", "risk_limit", false, nil, 0},
		{"manual", "risk_limit", true, func(od *ormo.InOutOrder) { od.EnterTag = core.EnterTagUserOpen }, 0},
	} {
		state := NewState()
		state.EnableRefusalLog()
		state.NotifyOrderRejected("a", order(tc.edit), tc.code, tc.enter)
		rows := refusedView(state, "a")
		if len(rows) != tc.rows {
			t.Errorf("%s: rows = %+v", tc.name, rows)
		}
		// order info is writable by the strategy: neither the detail nor the decision id is taken from it
		if len(rows) == 1 && (rows[0].Msg != "" || rows[0].AdviceRecordID != "") {
			t.Errorf("%s: text from order info: %+v", tc.name, rows[0])
		}
		if state.RejectCounts()[tc.code] != 1 {
			t.Errorf("%s: the refusal count changed: %v", tc.name, state.RejectCounts())
		}
	}
}

// The advice decision behind a refusal comes from the gate's answer; the event still carries the message.
func TestAdviceRefusalKeepsItsRecordID(t *testing.T) {
	port := &fixedAdvice{gate: strat.AdviceGate{Act: strat.AdviceBlock, Reason: strat.RejectAdviceStale, RecordID: "r1"}}
	job, _, events := advisedJob(t, port)
	jobStateOf(job).EnableRefusalLog()
	req := strat.EnterReq{Tag: "t", LegalCost: 500}
	if err := Of(job).SubmitEnter(&req); err != nil {
		t.Fatal(err.Short())
	}
	Of(job).Eng().FlushEvents()
	rows := refusedView(jobStateOf(job), job.Account)
	if len(rows) != 1 || rows[0].AdviceRecordID != "r1" || rows[0].Msg != "" || (*events)[0].Reject.Msg != "advice record r1" {
		t.Fatalf("rows %+v events %+v", rows, (*events)[0].Reject)
	}
}

func TestRefusalRecordsAreBoundedAndTheHookNeverPanics(t *testing.T) {
	state := NewState()
	state.EnableRefusalLog()
	long := strings.Repeat("é", 100_000)
	state.NoteRefusal(refusal.Refusal{Account: "a", Pair: long, Strategy: long, TimeFrame: long, Tag: long, Code: long, Msg: long, AdviceRecordID: long})
	r := refusedView(state, "a")[0]
	for name, v := range map[string]string{"pair": r.Pair, "strategy": r.Strategy, "timeframe": r.TimeFrame, "tag": r.Tag, "code": r.Code, "msg": r.Msg, "record": r.AdviceRecordID} {
		if len(v) > 200 || v == "" || !strings.HasPrefix(long, v) {
			t.Errorf("%s: %d bytes", name, len(v))
		}
	}
	// a broken log (writing to a nil map panics) is dropped, not propagated to the trading goroutine
	state.refusals.Store(&refusalLog{})
	state.NoteRefusal(refusal.Refusal{Account: "a"})
	if got := state.Refusals("a").Dropped; got != 1 {
		t.Fatalf("dropped = %d", got)
	}
}
