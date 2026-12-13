package venue

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/banbox/banbot/execution/dnum"
	hubpkg "github.com/banbox/banbot/execution/hub"
	storepkg "github.com/banbox/banbot/execution/store"
)


func TestDashboardStatusReadsCommittedReconciliationAndSamples(t *testing.T) {
	ctx := context.Background()
	account := hubTestBinding(t, hubTestRegistration().Account, new(atomic.Int32))
	defer account.Shutdown()
	borrow := account.Account.Borrow()
	defer borrow.Release()
	store := account.Account.Store()
	const dayStart = 86_400_000
	const reconciledAt = dayStart + 2
	if _, err := store.Reconcile(ctx, storepkg.AccountReconciliation{
		ID: "dashboard-reconciliation", AtMS: reconciledAt, AccountCash: dnum.Zero,
	}); err != nil {
		t.Fatal(err)
	}
	lossState := storepkg.LossStopState{
		LossStopStatus: storepkg.LossStopStatus{
			PausedUntilMS: dayStart + 100, TrippedAtMS: dayStart + 2,
			TrippedWindowMS: 60_000, TrippedLossRate: dnum.RequireFromString("0.1"),
			Policy: storepkg.LossStopPolicy{PauseMS: 98, Windows: []storepkg.LossStopWindow{
				{WindowMS: 60_000, MaxLossRate: dnum.RequireFromString("0.1")},
			}},
		},
		Samples: []storepkg.LossStopSample{
			{AtMS: dayStart - 1, Equity: dnum.NewFromInt(500)},
			{AtMS: dayStart + 1, Equity: dnum.NewFromInt(100)},
			{AtMS: dayStart + 2, Equity: dnum.NewFromInt(90)},
		},
	}
	if err := store.SaveLossStopState(ctx, lossState); err != nil {
		t.Fatal(err)
	}
	before, err := borrow.Snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	state, err := borrow.DashboardStatus(ctx, before.Checkpoint, dayStart)
	if err != nil || state.ReconciledAt != reconciledAt || state.PausedUntilMS != dayStart+100 ||
		state.DailyPeak == nil || !state.DailyPeak.Equal(dnum.NewFromInt(100)) || state.SenderPID != 0 {
		t.Fatalf("snapshot %+v, error %v", state, err)
	}
	hub, err := hubpkg.NewHub(func(context.Context, hubpkg.HubAccountRegistration) (hubpkg.HubAccountBinding, error) {
		return hubpkg.HubAccountBinding{Account: account.Account, Shutdown: func() error { return nil }}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	defer hub.Close()
	request := hubTestRegistration()
	if err := hub.Register(ctx, request); err != nil {
		t.Fatal(err)
	}
	client := hubpkg.NewLocalHubPort(hub)
	remote, err := client.DashboardStatus(ctx, request.Account, before.Checkpoint)
	trip := remote.LastLossStop
	if err != nil || remote.SenderPID != 0 || remote.ReconciledAt != reconciledAt ||
		trip == nil || trip.TrippedAtMS != lossState.TrippedAtMS || trip.PausedUntilMS != lossState.PausedUntilMS ||
		trip.WindowMS != lossState.TrippedWindowMS || !trip.LossRate.Equal(lossState.TrippedLossRate) {
		t.Fatalf("unexpected remote dashboard state %+v, trip %+v, error %v", remote, trip, err)
	}
	if plan, err := client.DashboardTargets(ctx, request.Account); err != nil || plan != nil {
		t.Fatalf("empty ledger targets %+v, error %v", plan, err)
	}
	foreign := request.Account
	foreign.Account = "unregistered"
	if _, err := client.DashboardStatus(ctx, foreign, before.Checkpoint); err == nil {
		t.Fatal("dashboard status returned for an unregistered account")
	}
	if _, err := client.DashboardTargets(ctx, foreign); err == nil {
		t.Fatal("dashboard targets returned for an unregistered account")
	}
	saved, err := store.LossStopState(ctx)
	if err != nil || len(saved.Samples) != len(lossState.Samples) || saved.TrippedAtMS != lossState.TrippedAtMS {
		t.Fatalf("dashboard changed saved loss-stop evidence: %+v, error %v", saved, err)
	}
	after, err := borrow.Snapshot(ctx)
	if err != nil || after.Checkpoint != before.Checkpoint {
		t.Fatalf("dashboard changed the checkpoint from %d to %d, error %v", before.Checkpoint, after.Checkpoint, err)
	}
}
