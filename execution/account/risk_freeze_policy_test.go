package account_test

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
	"github.com/banbox/banbot/execution/testkit"
)

type freezeRig struct {
	t        *testing.T
	dir      string
	key      ledger.AccountKey
	adapter  ledger.ExecutionAdapter
	registry *account.AccountRegistry
	service  *account.SharedAccount
	borrow   *account.SharedAccountBorrow
	now      int64
}

func newFreezeRig(t *testing.T) *freezeRig {
	t.Helper()
	paper, err := testkit.NewPaperAdapter(dnum.NewFromInt(1000), dnum.Zero, dnum.Zero)
	if err != nil {
		t.Fatal(err)
	}
	r := &freezeRig{t: t, dir: t.TempDir(), key: ledger.AccountKey{VenueSessionIdentity: "freeze", Account: "acc", SettlementDomain: "USDT"}, adapter: paper, now: 100}
	r.open()
	cash := dnum.NewFromInt(1000)
	r.cash("opening", ledger.Reconciliation, cash)
	return r
}

// open starts an account owner over the ledger file, as a process does.
func (r *freezeRig) open() {
	r.t.Helper()
	r.registry = &account.AccountRegistry{}
	owner, err := r.registry.Acquire(r.key)
	if err != nil {
		r.t.Fatal(err)
	}
	r.service, err = account.NewSharedAccount(owner, account.SharedExecutionOptions{
		StorePath: filepath.Join(r.dir, "ledger.db"), SenderLeaseDir: r.dir, Adapter: r.adapter, AuthoritativeSnapshot: true})
	if err != nil {
		r.t.Fatal(err)
	}
	r.borrow = r.service.Borrow()
	registry, service, borrow := r.registry, r.service, r.borrow
	r.t.Cleanup(func() { borrow.Release(); registry.Close(); _ = service.Close() })
}

func (r *freezeRig) restart() {
	r.t.Helper()
	r.borrow.Release()
	r.registry.Close()
	if err := r.service.Close(); err != nil {
		r.t.Fatal(err)
	}
	r.open()
}

func (r *freezeRig) cash(id string, kind ledger.CashEventKind, amount dnum.Dec) {
	r.t.Helper()
	if _, err := r.service.Store().ApplyCashEvent(context.Background(), ledger.CashEvent{ID: id, Kind: kind,
		AccountDelta: amount, Postings: []ledger.CashPosting{{Amount: amount}}, AtMS: r.now}); err != nil {
		r.t.Fatal(err)
	}
}

func (r *freezeRig) freeze(reason string) {
	r.t.Helper()
	r.now++
	if err := r.borrow.FreezeFailure(reason, r.now); err != nil {
		r.t.Fatal(err)
	}
}

func (r *freezeRig) reconcile() {
	r.t.Helper()
	r.now++
	if err := r.borrow.Reconcile("routine", r.now); err != nil {
		r.t.Fatal(err)
	}
}

// state is the frozen flag, the number of lifted freezes and the active causes in order.
func (r *freezeRig) state() (bool, uint64, []store.RiskFreezeCause) {
	r.t.Helper()
	snapshot, err := r.borrow.Snapshot(context.Background())
	if err != nil {
		r.t.Fatal(err)
	}
	freeze, err := r.service.Store().LoadRiskFreeze(context.Background())
	if err != nil {
		r.t.Fatal(err)
	}
	var ready bool
	if err := r.borrow.WithState(func(s *account.SharedAccount) error { ready = s.Reconciled(); return nil }); err != nil {
		r.t.Fatal(err)
	}
	if ready && snapshot.RiskFrozen {
		r.t.Fatal("a frozen account is published as reconciled")
	}
	if !snapshot.RiskFrozen {
		return false, *snapshot.RiskLifts, nil
	}
	return true, *snapshot.RiskLifts, freeze.ActiveCauses()
}

func (r *freezeRig) want(frozen bool, lifts uint64, causes ...string) {
	r.t.Helper()
	gotFrozen, gotLifts, active := r.state()
	got := make([]string, len(active))
	for i, c := range active {
		got[i] = c.Policy + ":" + c.Source
	}
	ok := gotFrozen == frozen && gotLifts == lifts && len(got) == len(causes)
	for i := 0; ok && i < len(got); i++ {
		// the source carries the occurrence checkpoint after the reason
		ok = len(got[i]) > len(causes[i]) && got[i][:len(causes[i])+1] == causes[i]+"/"
	}
	if !ok {
		r.t.Fatalf("frozen=%v lifts=%d causes=%v, want %v %d %v", gotFrozen, gotLifts, got, frozen, lifts, causes)
	}
}

func TestRiskFreezeLiftPolicyByReason(t *testing.T) {
	for reason, sticky := range map[string]bool{
		"factor-source-error": true, "time-series-source-error": true, "time-series-hub-facade-error": true,
		"time-series-environment-end-error": true, "funding-history/ev-1": false, "late-funding/ev-2": false,
		"private-stream-closed": false, "private-stream-shutdown": false, "private-stream-setup-shutdown": false,
		"private-report/7": false, "private-recovery/o-1": false, "private-periodic-reconcile": false,
		"private-periodic-pending-execution": false, "policy-cancellation-incomplete/r-1": false,
		"hub-startup-reconcile": false, "routine-7/unmatched-order": false,
	} {
		t.Run(reason, func(t *testing.T) {
			r := newFreezeRig(t)
			r.freeze(reason)
			r.reconcile()
			r.reconcile()
			if !sticky {
				r.want(false, 1)
				return
			}
			r.want(true, 0, "sticky:"+reason)
			if err := r.borrow.Unfreeze(context.Background(), "test"); err != nil {
				t.Fatal(err)
			}
			r.want(false, 1)
		})
	}
}

func TestRiskFreezeKeepsEveryReasonUntilCleared(t *testing.T) {
	r := newFreezeRig(t)
	r.freeze("private-report/1")
	r.freeze("factor-source-error")
	r.freeze("factor-source-error") // a repeated cause keeps its first record
	r.freeze("time-series-source-error")
	r.want(true, 0, "reconcile:private-report/1", "sticky:factor-source-error", "sticky:time-series-source-error")
	freeze, err := r.service.Store().LoadRiskFreeze(context.Background())
	if err != nil || freeze.SinceMS != 101 || freeze.Causes[1].SinceMS != 102 {
		t.Fatalf("since: %+v %v", freeze, err)
	}
	r.reconcile()
	r.want(true, 0, "sticky:factor-source-error", "sticky:time-series-source-error")
	r.freeze("private-report/2")
	r.want(true, 0, "sticky:factor-source-error", "sticky:time-series-source-error", "reconcile:private-report/2")
	r.reconcile()
	r.want(true, 0, "sticky:factor-source-error", "sticky:time-series-source-error")
	if freeze, err = r.service.Store().LoadRiskFreeze(context.Background()); err != nil || freeze.SinceMS != 101 {
		t.Fatalf("the freeze began at its first cause: %+v %v", freeze, err)
	}
	now := r.now + 1
	if err := r.borrow.ReconcileStartup("startup", now, nil); err != nil {
		t.Fatal(err)
	}
	r.want(false, 1)
	r.now = now
	r.reconcile()
	r.want(false, 1)
	// a new freeze starts a new record
	r.freeze("private-report/3")
	r.want(true, 1, "reconcile:private-report/3")
}

func TestRiskFreezeCauseListIsBounded(t *testing.T) {
	r := newFreezeRig(t)
	for i := range 20 {
		r.freeze("private-report/x" + string(rune('a'+i)))
	}
	r.freeze("factor-source-error")
	_, _, causes := r.state()
	if len(causes) != 16 || causes[0].Policy != store.FreezeSticky && causes[15].Policy != store.FreezeSticky {
		t.Fatalf("a sticky cause must be kept: %d %+v", len(causes), causes)
	}
	r.reconcile()
	r.want(true, 0, "sticky:factor-source-error")
}

// A restarted process lifts a sticky freeze through its start-up reconciliation, but only when the venue matches.
func TestRiskFreezeStickyAcrossRestart(t *testing.T) {
	r := newFreezeRig(t)
	r.freeze("time-series-source-error")
	r.restart()
	r.want(true, 0, "sticky:time-series-source-error")
	r.reconcile()
	r.want(true, 0, "sticky:time-series-source-error")

	r.cash("withdrawn", ledger.ExternalCashChange, dnum.NewFromInt(-5))
	r.restart()
	r.now++
	if err := r.borrow.ReconcileStartup("startup", r.now, nil); err == nil {
		t.Fatal("start-up lifted a freeze although the venue differs")
	}
	if frozen, lifts, causes := r.state(); !frozen || lifts != 0 || len(causes) != 2 {
		t.Fatalf("%v %d %+v", frozen, lifts, causes)
	}

	r.cash("returned", ledger.ExternalCashChange, dnum.NewFromInt(5))
	r.restart()
	r.now++
	if err := r.borrow.ReconcileStartup("startup", r.now, nil); err != nil {
		t.Fatal(err)
	}
	r.want(false, 1)
}

// A freeze persisted without causes (an earlier version) is one a reconciliation lifts.
func TestRiskFreezeWithoutPolicyIsLiftedByReconcile(t *testing.T) {
	r := newFreezeRig(t)
	r.freeze("factor-source-error")
	if err := r.service.Store().SaveStrategyCheckpoint(context.Background(), "account-risk", "risk-freeze-v1",
		[]byte(`{"since_ms":101,"source":"factor-source-error/3","reason":"old"}`)); err != nil {
		t.Fatal(err)
	}
	r.restart()
	if _, _, causes := r.state(); len(causes) != 1 || causes[0].Policy != store.FreezeLiftsOnReconcile || causes[0].Reason != "old" {
		t.Fatalf("legacy causes: %+v", causes)
	}
	r.reconcile()
	r.want(false, 1)

	// a later cause joins the legacy one without changing its policy
	r.freeze("private-report/1")
	if err := r.service.Store().SaveStrategyCheckpoint(context.Background(), "account-risk", "risk-freeze-v1",
		[]byte(`{"since_ms":101,"source":"old-cause/3"}`)); err != nil {
		t.Fatal(err)
	}
	r.freeze("factor-source-error")
	r.want(true, 1, "reconcile:old-cause", "sticky:factor-source-error")
}
