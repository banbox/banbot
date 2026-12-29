package venue

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/execution/account"
)

// A persisted freeze is lifted only by the operator path re-running the reconciliation: it stays while the cause
// holds, and once lifted the stopped report worker runs again. The cause is readable afterwards.
func TestUnfreezeReverifiesAndRestartsReports(t *testing.T) {
	rig := newReportRig(t)
	rig.fake.Set(func() { rig.fake.snapErr = errors.New("venue says no?signature=secret") })
	rig.fake.reports <- account.BanexgStreamReport{AccountChanged: true}
	select {
	case <-rig.b.Service().ReportDone:
	case <-time.After(5 * time.Second):
		t.Fatal("failing reconcile did not stop the worker")
	}
	if !rig.frozen() {
		t.Fatal("not frozen")
	}
	rec, err := rig.b.Service().AccountStore.LoadRiskFreeze(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(rec.Source, "private-account-reconcile") || !strings.Contains(rec.Reason, "venue says no") ||
		strings.Contains(rec.Reason, "secret") || rec.SinceMS <= 0 {
		t.Fatalf("record = %+v", rec)
	}

	if err := rig.b.Unfreeze(context.Background(), "admin"); err == nil || !strings.Contains(err.Error(), "stays frozen") {
		t.Fatalf("unfreeze while the cause holds: %v", err)
	}
	if !rig.frozen() || rig.ready() || rig.alive() {
		t.Fatal("a refused unfreeze changed the account")
	}

	// a real adapter opens a new stream per subscription; the fake hands out its current channel
	rig.fake.Set(func() { rig.fake.snapErr = nil; rig.fake.reports = make(chan account.BanexgStreamReport, 8) })
	if err := rig.b.Unfreeze(context.Background(), "admin"); err != nil {
		t.Fatal(err)
	}
	if rig.frozen() || !rig.ready() || !rig.alive() {
		t.Fatalf("frozen=%v ready=%v alive=%v", rig.frozen(), rig.ready(), rig.alive())
	}
	if rig.errs, err = rig.b.ReportErrors(); err != nil {
		t.Fatal(err)
	}
	rig.wake()
	rig.assertHealthy("after unfreeze")
	if err := rig.b.Unfreeze(context.Background(), "admin"); err != nil {
		t.Fatal("unfreezing a healthy account must be a no-op", err)
	}
}
