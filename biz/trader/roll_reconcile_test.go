package trader

import (
	"encoding/json"
	"os"
	"testing"

	"github.com/banbox/banbot/strat/engine"

	"github.com/banbox/banbot/biz/account"
	"github.com/banbox/banbot/biz/orders"
	"github.com/banbox/banbot/biz/rolls"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"go.uber.org/zap"
)

type intentMgr struct {
	fakeRollMgr
	pending []*strat.EnterReq
}

func (m *intentMgr) PendingRollEntries(*strat.StratJob, *engine.State) []*strat.EnterReq {
	return m.pending
}

// A process that starts after the roll took effect with the old leg still open (restart between the decision and
// the exit) closes it once and holds one entry on the contract in effect; running the reconcile again, or with an
// entry the manager recorded for the same leg, does not duplicate either.
func TestReconcileRollsAfterRestart(t *testing.T) {
	env, _, inss, od := rollSetup(t, "auto")
	st := env.deps.Strategies
	job := rollJob(env)
	line := orm.NewFactorLine(inss[0].ID, []orm.AdjPoint{
		{StartMS: env.ms("2024-03-01 00:00"), Factor: 1, Share: 1, SubID: inss[1].ID, Ins: inss[1]},
		{StartMS: env.ms("2024-03-06 21:00"), Factor: 5000.0 / 5100.0, Share: 1, SubID: inss[2].ID, Ins: inss[2]},
	})
	st.NoteRollLine(inss[0].ID, line)
	st.NoteMapped(inss[0].ID, inss[2], env.ms("2024-03-06 21:00"))

	mgr := &intentMgr{}
	mgrOf := func(string) account.IOrderMgr { return mgr }
	if !st.FirstRollCheck(inss[0].ID) || st.FirstRollCheck(inss[0].ID) {
		t.Fatal("the reconcile must be due once per series")
	}
	rolls.ReconcileRolls(st, mgrOf, inss[0].ID, zap.NewNop())
	if len(mgr.exits) != 1 || mgr.exits[0] != od || mgr.req.Tag != core.ExitTagRoll {
		t.Fatalf("old leg: %v", mgr.exits)
	}
	// the entry the manager recorded for the same leg is the one the roll holds
	mgr.pending = []*strat.EnterReq{strat.RollEntryRequest(job.Strat.Name, od.ID, od.EnterTag, od.Short, 2, 0, 0, 0, 1)}
	rolls.ReconcileRolls(st, mgrOf, inss[0].ID, zap.NewNop())
	if !engine.Of(job).TakeRollEntries() || len(engine.Of(job).ExecutionSnapshot().Entrys) != 1 {
		t.Fatalf("held entries: %+v", engine.Of(job).ExecutionSnapshot().Entrys)
	}
	if engine.Of(job).ExecutionSnapshot().Entrys[0].CommandID != strat.RollEntryCommandID(od.ID) {
		t.Fatalf("the entry carries the identity of the old leg: %q", engine.Of(job).ExecutionSnapshot().Entrys[0].CommandID)
	}
}

// The entry leg of a roll is recorded in the Hub journal before the old leg is sent, survives a restart of the
// manager (state file), and is closed once the entry request has an outcome.
func TestHubRollIntentJournal(t *testing.T) {
	env, _, inss, od := rollSetup(t, "auto")
	job := rollJob(env)
	m := reviewMgr(t)
	m.Deps = env.deps
	m.Jobs = map[orders.TSJobIdentity]*strat.StratJob{{Strategy: job.Strat.Name, Symbol: job.Ins.Symbol, TimeFrame: job.TimeFrame}: job}
	// the order lives on ag2404 and was signalled by ag888
	od.SetSignal(job.Ins.ID, job.Ins.Symbol)
	if err := m.NoteRollExits([]*ormo.InOutOrder{od}); err != nil {
		t.Fatal(err)
	}
	key := strat.RollEntryCommandID(od.ID)
	if in := m.Journal.RollIntents[key]; in == nil || in.Qty != 2 || in.FromSymbol != "ag2404" || in.Placed {
		t.Fatalf("intent: %+v", m.Journal.RollIntents)
	}
	// a restart: the journal is read back from the state file
	body, err := os.ReadFile(m.Config.StatePath)
	if err != nil {
		t.Fatal(err)
	}
	var back orders.HubOrderJournal
	if err := json.Unmarshal(body, &back); err != nil || back.RollIntents[key] == nil {
		t.Fatalf("intent not persisted: %v %s", err, body)
	}
	env.deps.Strategies.NoteMapped(job.Ins.ID, inss[2], 1)
	reqs := m.PendingRollEntries(job, env.deps.Strategies)
	if len(reqs) != 1 || reqs[0].CommandID != key || reqs[0].Amount != 2 || !reqs[0].Rolled {
		t.Fatalf("pending: %+v", reqs)
	}
	// recording again changes nothing; a placed entry is no longer pending
	if err := m.NoteRollExits([]*ormo.InOutOrder{od}); err != nil || len(m.Journal.RollIntents) != 1 {
		t.Fatal("a replayed roll recorded a second intent")
	}
	m.Mu.Lock()
	m.MarkRollDoneLocked(reqs[0], nil)
	m.Mu.Unlock()
	if len(m.PendingRollEntries(job, env.deps.Strategies)) != 0 {
		t.Fatal("a placed roll entry is still pending")
	}
}
