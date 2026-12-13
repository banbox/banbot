package orders

import (
	exacct "github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/strat/engine"

	"context"
	"encoding/json"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/banbox/banbot/execution/ledger"

	"github.com/banbox/banbot/biz"
	dashboardpkg "github.com/banbox/banbot/biz/dashboard"
	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/hub"
	"github.com/banbox/banbot/execution/store"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banbot/strat"
)

func hubProjectionTestManager(t *testing.T) *HubOrderMgr {
	t.Helper()
	i := ledger.Instrument{ID: "BTC", Version: "v1", Valuation: "linear_perpetual", SettlementCurrency: "USD", QuantityStep: dnum.RequireFromString("0.1"), ContractSize: dnum.NewFromInt(1), PriceTick: dnum.NewFromInt(1), MoneyScale: 3}
	return &HubOrderMgr{Deps: &biz.RuntimeDeps{
		Env:    &rtenv.Env{Clock: btime.NewClockState(true, nil)},
		Orders: ormo.NewOrderState(), Strategies: engine.NewState(), DefaultAccount: "robot"}, Config: biz.HubOrderBridgeConfig{StatePath: filepath.Join(t.TempDir(), "robot.json"), Bridge: biz.SharedOrderBridgeConfig{Instruments: map[string]ledger.Instrument{"BTC": i}, Strategies: map[string]biz.SharedStrategyBinding{"ts": {ID: "a"}}}}, Journal: HubOrderJournal{Session: "session", Lots: map[string]*HubProjectedLot{}, FillTotals: map[string]hubFillTotal{}, OrderKinds: map[string]map[string]ledger.IntentKind{}}, Jobs: map[SharedJobIdentity]*strat.StratJob{}, Pending: map[string]ledger.PendingDefinition{}, Ctx: context.Background()}
}

func TestHubProjectionExactCumulativeNotionalExcludesAccountPostings(t *testing.T) {
	m := hubProjectionTestManager(t)
	records := map[string]exacct.TimeSeriesProjectionRecord{hubLotKey("a", "lot"): {TimeSeriesLotKey: exacct.TimeSeriesLotKey{Strategy: "a", Lot: "lot"}, Metadata: store.TimeSeriesMetadata{Symbol: "BTC"}}}
	cost := func(report ledger.FillReport, a, b int64) map[int64]dnum.Dec {
		body, _ := json.Marshal(report)
		event := store.CommittedEvent{Kind: "ExchangeFill", Payload: body, Ledger: []ledger.LedgerEntry{{ID: 1, Strategy: "a", Lot: "lot", QuantityDelta: a}, {ID: 2, Strategy: "factor", Lot: "other", QuantityDelta: b}, {ID: 3, Kind: "RealAccountFill", QuantityDelta: a + b}}}
		got, err := m.eventCostsLocked(event, records)
		if err != nil {
			t.Fatal(err)
		}
		return got
	}
	first := cost(ledger.FillReport{OrderID: "venue", Steps: 5, Price: dnum.NewFromInt(100)}, 3, 2)
	if !first[1].Equal(dnum.NewFromInt(30)) || !first[2].Equal(dnum.NewFromInt(20)) || !first[3].IsZero() {
		t.Fatal("actual position posting counted twice", first)
	}
	next := cost(ledger.FillReport{OrderID: "venue", Steps: 10, Cumulative: true, Price: dnum.NewFromInt(120), Cost: dnum.NewFromInt(120)}, 2, 3)
	if !next[1].Equal(dnum.NewFromInt(28)) || !next[2].Equal(dnum.NewFromInt(42)) {
		t.Fatal("cumulative report treated lifetime average as incremental fill", next)
	}
	body, _ := json.Marshal(m.Journal)
	var restored HubOrderJournal
	if err := json.Unmarshal(body, &restored); err != nil {
		t.Fatal(err)
	}
	m.Journal = restored
	final := cost(ledger.FillReport{OrderID: "venue", Steps: 12, Cumulative: true, Price: dnum.NewFromInt(130), Cost: dnum.NewFromInt(156)}, 1, 1)
	if !final[1].Equal(dnum.NewFromInt(18)) || !final[2].Equal(dnum.NewFromInt(18)) {
		t.Fatal("cumulative highwater lost on restart", final)
	}
}

func TestHubProjectionEventTimeExitMetadataAndLostAcknowledgement(t *testing.T) {
	m := hubProjectionTestManager(t)
	if m.Deps.Trading == nil {
		m.Deps.Trading = biz.NewTradingState()
	}
	dashboard, stopDashboard := m.Deps.Trading.SubscribeDashboardChanges(m.Deps.DefaultAccount, true, true)
	defer stopDashboard()
	payload, _ := json.Marshal(TimeSeriesEntryPayload{QuantitySteps: 10, Request: strat.EnterReq{Amount: 1}, SID: 1})
	entry := store.TimeSeriesMetadata{OrderID: 1, StrategyName: "ts", Symbol: "BTC", TimeFrame: "1m", Payload: payload}
	exit := entry
	exit.ExitTag = "exit"
	exit.ExitQuantitySteps = 5
	exit.ExitConditions = &ledger.IntentConditions{Limit: dnum.NewFromInt(110)}
	latest := exit
	latest.ExitQuantitySteps = 3
	latest.ExitConditions = &ledger.IntentConditions{Limit: dnum.NewFromInt(120)}
	record := exacct.TimeSeriesProjectionRecord{TimeSeriesLotKey: exacct.TimeSeriesLotKey{Strategy: "a", Lot: "lot"}, Metadata: latest}
	acceptEntry, _ := json.Marshal(store.StrategyAcceptedEvent{Strategy: "a", Lot: "lot", Kind: ledger.EntryIntent, Metadata: &entry})
	acceptExit, _ := json.Marshal(store.StrategyAcceptedEvent{Strategy: "a", Lot: "lot", Kind: ledger.ExitIntent, Metadata: &exit})
	fillEntry, _ := json.Marshal(ledger.FillReport{OrderID: "entry", Steps: 10, Price: dnum.NewFromInt(100)})
	fillExit, _ := json.Marshal(ledger.FillReport{OrderID: "exit", Steps: 5, Price: dnum.NewFromInt(110)})
	events := []store.CommittedEvent{{ID: "accepted-entry", Kind: "StrategyAccepted", Checkpoint: 1, Payload: acceptEntry}, {ID: "filled-entry", Kind: "ExchangeFill", Checkpoint: 2, Payload: fillEntry, Ledger: []ledger.LedgerEntry{{ID: 1, Strategy: "a", Lot: "lot", QuantityDelta: 10}}}, {ID: "accepted-exit", Kind: "StrategyAccepted", Checkpoint: 3, Payload: acceptExit}, {ID: "filled-exit", Kind: "ExchangeFill", Checkpoint: 4, Payload: fillExit, Ledger: []ledger.LedgerEntry{{ID: 2, Strategy: "a", Lot: "lot", QuantityDelta: -5, RealizedPnL: dnum.NewFromInt(5)}}}}
	page := exacct.TimeSeriesProjectionPage{Snapshot: ledger.AccountSnapshot{Checkpoint: 4}, Records: []exacct.TimeSeriesProjectionRecord{record}, Events: events, Pending: []ledger.PendingDefinition{{Order: ledger.PendingOrder{Strategy: "a", Lot: "lot", Entry: ledger.EligibleIntent{QuantitySteps: 10}, Exit: &ledger.EligibleIntent{QuantitySteps: 3, Conditions: ledger.IntentConditions{Limit: dnum.NewFromInt(120)}}}}}}
	dir, err := os.MkdirTemp("", "hub-project-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	listener, err := net.Listen("unix", filepath.Join(dir, "s"))
	if err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	cursor := int64(0)
	acks := 0
	server := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		if r.URL.Path == "/v1/ts-projection" {
			p := page
			p.Cursor = cursor
			json.NewEncoder(w).Encode(map[string]any{"Result": p})
		} else {
			acks++
			if acks == 1 {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			var req struct{ Through int64 }
			json.NewDecoder(r.Body).Decode(&req)
			cursor = max(cursor, req.Through)
			w.Write([]byte(`{}`))
		}
	})}
	go server.Serve(listener)
	defer server.Close()
	client := hub.NewHubClient(filepath.Join(dir, "s"))
	defer client.Close()
	m.Config.Client = client
	var callbacks []*ormo.InOutOrder
	m.callback = func(od *ormo.InOutOrder, _ bool) { callbacks = append(callbacks, od) }
	job := &strat.StratJob{Ins: &orm.Instrument{ID: 1, Symbol: "BTC"}, Strat: &strat.TradeStrat{
		Spec: strat.Spec{
			Name: "ts",
		},
	}, TimeFrame: "1m"}
	var accepted *ormo.InOutOrder
	job.Strat.OnOrderChange = func(_ *strat.StratJob, od *ormo.InOutOrder, kind int) {
		if kind == strat.OdChgExit {
			accepted = od
		}
	}
	m.Jobs[SharedJobIdentity{"ts", "BTC", "1m"}] = job
	// First ACK is lost after its callback/state journal commit. Retry skips the
	// committed fact rather than delivering acceptance/fills a second time.
	if err = m.Poll(false); err == nil {
		t.Fatal("injected ACK failure missing")
	}
	if err = m.Poll(false); err != nil {
		t.Fatal(err)
	}
	if len(callbacks) != 2 {
		t.Fatal("lost ACK duplicated fill callbacks", len(callbacks))
	}
	for _, want := range []dashboardpkg.Change{
		{OrderID: 1, Kind: strat.OdChgEnter}, {Balance: true}, {OrderID: 1, Kind: strat.OdChgEnterFill},
		{OrderID: 1, Kind: strat.OdChgExit}, {Balance: true}, {OrderID: 1, Kind: strat.OdChgExitFill},
	} {
		select {
		case got := <-dashboard:
			if got != want {
				t.Fatalf("dashboard change = %+v, want %+v", got, want)
			}
		default:
			t.Fatalf("missing dashboard change %+v", want)
		}
	}
	if len(dashboard) != 0 {
		t.Fatal("lost ACK duplicated dashboard changes")
	}
	if callbacks[0].Exit != nil || callbacks[0].Enter.Average != 100 || callbacks[0].Enter.Filled != 1 || callbacks[0].Profit != 0 {
		t.Fatal("entry callback saw later exit snapshot", callbacks[0])
	}
	if accepted == nil || accepted.Exit == nil || accepted.Exit.Amount != 0.5 || accepted.Exit.Price != 110 {
		t.Fatal("exit acceptance leaked later edit", accepted)
	}
	if callbacks[1].Enter.Average != 100 || callbacks[1].Exit.Average != 110 || callbacks[1].Exit.Filled != 0.5 || callbacks[1].Profit != 5 {
		t.Fatal("event-time exit costs lost", callbacks[1])
	}
}
