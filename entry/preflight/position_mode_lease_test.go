package preflight

import (
	"context"
	"errors"
	"testing"

	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// switchVenue is a linear venue session whose account position mode can be read and switched.
type switchVenue struct {
	banexg.Venue
	mode  *string
	calls *int
}

func (v switchVenue) Info() *banexg.ExgInfo {
	return &banexg.ExgInfo{ID: "binance", MarketType: banexg.MarketLinear}
}
func (v switchVenue) GetExg() *banexg.Exchange {
	return &banexg.Exchange{ExgInfo: v.Info(), PositionModes: banexg.PositionModeCaps{Hedge: true}}
}
func (v switchVenue) SetNetDisable(bool) {}
func (v switchVenue) Close() *errs.Error { return nil }
func (v switchVenue) FetchPositionMode(map[string]interface{}) (string, *errs.Error) {
	return *v.mode, nil
}
func (v switchVenue) SetPositionMode(mode string, _ map[string]interface{}) *errs.Error {
	*v.calls++
	*v.mode = mode
	return nil
}

func switchWith(t *testing.T, account, leaseDir string, mode *string, calls *int) ([]PositionModeSwitch, error) {
	t.Helper()
	cfg, _ := loadReportConfigText(t, reportConfig)
	return SwitchAccountPositionMode(context.Background(), cfg, account, banexg.PosModeHedge, AccountsOptions{
		Env: "prod", LeaseDir: leaseDir,
		NewVenue: func(string, map[string]interface{}) (banexg.Venue, *errs.Error) {
			return switchVenue{mode: mode, calls: calls}, nil
		},
	})
}

// A running production bot holds the lease of "<venue id>:<env>" + account (the key its fenced sender derives
// with Venue.SessionIdentity); the switch is refused while it does and succeeds, releasing the lease, otherwise.
func TestSwitchPositionModeTakesTheAccountLease(t *testing.T) {
	dir := t.TempDir()
	mode, calls := banexg.PosModeOneWay, 0
	holder := func(account string) func() error {
		release, err := store.AcquireStoreLease(store.SenderIdentity(ledger.AccountKey{VenueSessionIdentity: "binance:prod", Account: account}), dir)
		if err != nil {
			t.Fatal(err)
		}
		return release
	}
	release := holder("good")
	if _, err := switchWith(t, "good", dir, &mode, &calls); !errors.Is(err, ErrAccountBusy) {
		t.Fatalf("switch while a bot holds the lease: err = %v, want ErrAccountBusy", err)
	}
	if calls != 0 || mode != banexg.PosModeOneWay {
		t.Fatalf("the refused switch reached the venue: calls=%d mode=%s", calls, mode)
	}
	// another account of the same venue is a different physical account
	otherRelease := holder("bad")
	if res, err := switchWith(t, "good", dir, &mode, &calls); !errors.Is(err, ErrAccountBusy) || res != nil {
		t.Fatalf("lease of the other account must not matter: res=%v err=%v", res, err)
	}
	_ = otherRelease()
	if err := release(); err != nil {
		t.Fatal(err)
	}
	res, err := switchWith(t, "good", dir, &mode, &calls)
	if err != nil || len(res) != 1 || !res[0].Changed || res[0].After != banexg.PosModeHedge || calls != 1 {
		t.Fatalf("switch without a holder: res=%+v err=%v calls=%d", res, err, calls)
	}
	// the switch released its lease: a bot can take the account afterwards
	again := holder("good")
	_ = again()
}

func TestSwitchPositionModeWithoutLeaseDirTakesNoLease(t *testing.T) {
	mode, calls := banexg.PosModeOneWay, 0
	if _, err := switchWith(t, "good", "", &mode, &calls); err != nil || calls != 1 {
		t.Fatalf("err=%v calls=%d", err, calls)
	}
}

func (v switchVenue) CreateOrder(string, string, string, float64, float64, map[string]interface{}) (*banexg.Order, *errs.Error) {
	return nil, nil
}
func (v switchVenue) CancelOrder(string, string, map[string]interface{}) (*banexg.Order, *errs.Error) {
	return nil, nil
}
