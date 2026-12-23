package venue

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
)

type setupFailureAdapter struct {
	*fakeExecutionAdapter
	reports func(context.Context) (<-chan account.BanexgStreamReport, error)
}

func (a *setupFailureAdapter) Reports(ctx context.Context) (<-chan account.BanexgStreamReport, error) {
	return a.reports(ctx)
}

func reportSetupService(t *testing.T, reports func(context.Context) (<-chan account.BanexgStreamReport, error)) *account.SharedAccountBorrow {
	t.Helper()
	registry := &account.AccountRegistry{}
	owner, err := registry.Acquire(testIntent(ledger.Buy).Account)
	if err != nil {
		t.Fatal(err)
	}
	service, err := account.NewSharedAccount(owner, account.SharedExecutionOptions{StorePath: filepath.Join(t.TempDir(), "execution.db"), SenderLeaseDir: t.TempDir(), Adapter: &setupFailureAdapter{fakeExecutionAdapter: &fakeExecutionAdapter{}, reports: reports}})
	if err != nil {
		t.Fatal(err)
	}
	service.Ready = true
	borrow := service.Borrow()
	t.Cleanup(func() { borrow.Release(); registry.Close(); service.Close() })
	return borrow
}

func TestPrivateReportRegistrationFailureJoinsAcceptedSource(t *testing.T) {
	for _, queued := range []bool{false, true} {
		t.Run(map[bool]string{false: "empty", true: "unsettled-hint"}[queued], func(t *testing.T) {
			failure := errors.New("private registration failed after opening source")
			joined := make(chan struct{})
			borrow := reportSetupService(t, func(ctx context.Context) (<-chan account.BanexgStreamReport, error) {
				stream := make(chan account.BanexgStreamReport, 1)
				if queued {
					stream <- account.BanexgStreamReport{UnassignedExchangeID: "manual-order"}
				}
				go func() { <-ctx.Done(); close(joined); close(stream) }()
				return stream, failure
			})
			err := borrow.StartReports()
			if !errors.Is(err, failure) {
				t.Fatal("registration error lost", err)
			}
			select {
			case <-joined:
			default:
				t.Fatal("failed registration returned before accepted source joined")
			}
			if borrow.Service().Ready || borrow.Service().ReportDone != nil {
				t.Fatal("failed registration retained admission or a registered worker")
			}
			snapshot, readErr := borrow.Snapshot(context.Background())
			if readErr != nil || snapshot.RiskFrozen != queued {
				t.Fatal("unsettled hints did not preserve durable recovery freeze", snapshot, readErr)
			}
			if queued && !strings.Contains(err.Error(), "recovery hints remain unsettled") {
				t.Fatal("unsettled source error missing", err)
			}
			closeErr := borrow.Service().Close()
			if queued != (closeErr != nil) {
				t.Fatal("source shutdown evidence lost at service close", closeErr)
			}
			opts := borrow.Service().Opts
			reopened, openErr := store.OpenStoreWithLeaseDir(opts.StorePath, borrow.Service().AccountStore.Account(), opts.SenderLeaseDir)
			if openErr != nil {
				t.Fatal(openErr)
			}
			defer reopened.Close()
			recovered, readErr := reopened.Snapshot(context.Background())
			if readErr != nil || recovered.RiskFrozen != queued {
				t.Fatal("source registration recovery freeze did not survive reopen", recovered, readErr)
			}
		})
	}
}

func TestPrivateReportNilRegistrationClosesAdmission(t *testing.T) {
	borrow := reportSetupService(t, func(context.Context) (<-chan account.BanexgStreamReport, error) { return nil, nil })
	if err := borrow.StartReports(); err == nil || borrow.Service().Ready {
		t.Fatal("nil registered stream retained account admission", err)
	}
}

func TestPrivateReportCompletedWorkerCannotMasqueradeAsRegistered(t *testing.T) {
	borrow := reportSetupService(t, func(context.Context) (<-chan account.BanexgStreamReport, error) {
		stream := make(chan account.BanexgStreamReport)
		close(stream)
		return stream, nil
	})
	if err := borrow.StartReports(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-borrow.Service().ReportDone:
	case <-time.After(time.Second):
		t.Fatal("closed source worker did not join")
	}
	if err := borrow.StartReports(); err == nil {
		t.Fatal("dead report worker reported successful registration")
	}
}

// reopeningReports opens a new channel per subscription, the first with two reports already queued.
type reopeningReports struct {
	*PaperAdapter
	opened int
	broken atomic.Bool
}

func (a *reopeningReports) Snapshot(ctx context.Context) (ledger.VenueSnapshot, error) {
	if a.broken.Load() {
		return ledger.VenueSnapshot{}, errors.New("mismatch")
	}
	return a.PaperAdapter.Snapshot(ctx)
}

func (a *reopeningReports) Reports(ctx context.Context) (<-chan account.BanexgStreamReport, error) {
	a.opened++
	stream := make(chan account.BanexgStreamReport, 2)
	if a.opened == 1 {
		a.broken.Store(true)
		stream <- account.BanexgStreamReport{AccountChanged: true}
		stream <- account.BanexgStreamReport{AccountChanged: true}
	}
	go func() { <-ctx.Done(); close(stream) }()
	return stream, nil
}

// A venue reports one outside trade as several events: the hints queued behind the one that froze the account are
// covered by the reconciliation that lifts the freeze, which must then restart the reports without a process restart.
func TestUnfreezeRestartsReportsAfterQueuedHints(t *testing.T) {
	borrow, venue := strategyService(t, true)
	source := &reopeningReports{PaperAdapter: venue}
	borrow.Service().Opts.Adapter = source
	if err := borrow.StartReports(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-borrow.Service().ReportDone:
	case <-time.After(5 * time.Second):
		t.Fatal("the worker did not stop on the failed reconciliation")
	}
	source.broken.Store(false)
	if err := borrow.Unfreeze(context.Background(), "admin"); err != nil {
		t.Fatal(err)
	}
	if source.opened != 2 {
		t.Fatalf("reports opened %d times", source.opened)
	}
}
