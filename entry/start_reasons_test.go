package entry_test

import (
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/banbox/banbot/cli/cmdkit"
	"github.com/banbox/banbot/entry"
	exacct "github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
	"github.com/banbox/banbot/execution/venue"
	"github.com/banbox/banbot/internal/botlease"
	"github.com/banbox/banbot/internal/startfail"
)

// Every error of the module's class table says whether it refuses a start, and one that does is reported with that
// reason on the fatal line, also when it is wrapped.
func TestEveryErrorDeclaresItsStartReason(t *testing.T) {
	values := map[string]error{
		"var execution/account.ErrLeaseBound":                       exacct.ErrLeaseBound,
		"var execution/account.ErrCapitalExceedsBalance":            exacct.ErrCapitalExceedsBalance,
		"var execution/account.ErrPaperNotFlat":                     exacct.ErrPaperNotFlat,
		"var execution/account.ErrReconciliationOrderAbsent":        exacct.ErrReconciliationOrderAbsent,
		"var execution/account.ErrReconciliationCashMismatch":       exacct.ErrReconciliationCashMismatch,
		"var execution/account.ErrReconciliationPositionMismatch":   exacct.ErrReconciliationPositionMismatch,
		"var execution/store.ErrReconciliationCashMismatch":         store.ErrReconciliationCashMismatch,
		"var execution/store.ErrReconciliationPositionMismatch":     store.ErrReconciliationPositionMismatch,
		"var execution/store.ErrMoneyScaleConflict":                 store.ErrMoneyScaleConflict,
		"var execution/store.ErrLeaseHeld":                          store.ErrLeaseHeld,
		"var execution/store.ErrPolicyCancellationRecoveryRequired": store.ErrPolicyCancellationRecoveryRequired,
		"var execution/venue.ErrOldContractUnits":                   venue.ErrOldContractUnits,
		"var execution/store.ErrContractSizeUnits":                  store.ErrContractSizeUnits,
		"type entry.oldContractUnitsError":                          entry.NewOldContractUnitsError(),
		"var execution/venue.ErrClockSkew":                          venue.ErrClockSkew,
		"type execution/venue.ClockSkewError":                       &venue.ClockSkewError{},
		"var execution/ledger.ErrUnsupported":                       ledger.ErrUnsupported,
		"type execution/ledger.UnsupportedError":                    &ledger.UnsupportedError{Feature: "x"},
		"var internal/botlease.ErrSuperseded":                       botlease.ErrSuperseded,
		"type execution/account.RegistrationRefusedError":           &exacct.RegistrationRefusedError{Changes: []exacct.RegistrationChange{{Field: "leverage", Rule: "r"}}},
	}
	read := func(path string) map[string]string {
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		out := map[string]string{}
		for _, line := range strings.Split(string(raw), "\n") {
			if f := strings.Fields(line); len(f) == 3 && !strings.HasPrefix(line, "#") {
				out[f[0]+" "+f[1]] = f[2]
			}
		}
		return out
	}
	classes, reasons := read("../cli/cmdkit/testdata/error_classes.txt"), read("testdata/start_reasons.txt")
	for name := range classes {
		if reasons[name] == "" {
			t.Errorf("%s: say in testdata/start_reasons.txt whether it refuses a start", name)
		}
	}
	for name, reason := range reasons {
		if classes[name] == "" {
			t.Errorf("%s: no longer an error of the module", name)
		}
		if reason == "-" {
			continue
		}
		err := values[name]
		if err == nil {
			t.Errorf("%s: add its value to this test", name)
			continue
		}
		wrapped := errors.Join(errors.New("first"), fmt.Errorf("start: %w", err))
		if got, _ := cmdkit.ClassifyError(wrapped); got.Reason != reason {
			t.Errorf("%s: reason %q, want %q", name, got.Reason, reason)
		}
	}
	err := startfail.Refuse(errors.New("boom"), "instrument_mismatch", map[string]any{"instrument": "BTC"})
	got, _ := cmdkit.ClassifyError(&exacct.UnmanagedPositionsError{Positions: 1, Err: err})
	if got.Reason != "instrument_mismatch" || got.Params["instrument"] != "BTC" {
		t.Fatalf("fatal = %+v", got)
	}
}
