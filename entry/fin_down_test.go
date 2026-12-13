package entry

import (
	"slices"
	"testing"
	"time"

	"github.com/banbox/banbot/orm/fin"
)

func TestFinDownOptions(t *testing.T) {
	opts, err := finDownOptions(" income, fin_valuation ,", "20230101", true, time.UTC, 77)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(opts.Statements, []string{fin.FinIncome, fin.FinValuation}) || !opts.Force || opts.NowMS != 77 ||
		opts.SinceMS != time.Date(2023, 1, 1, 0, 0, 0, 0, time.UTC).UnixMilli() {
		t.Fatalf("options: %+v", opts)
	}
	if opts, err := finDownOptions("", "", false, time.UTC, 1); err != nil || opts.Statements != nil || opts.SinceMS != 0 || opts.Force {
		t.Fatalf("defaults: %+v %v", opts, err)
	}
	if _, err := finDownOptions("incme", "", false, time.UTC, 1); err == nil {
		t.Fatalf("an unknown statement must be rejected")
	}
	if _, err := finDownOptions("", "not a time", false, time.UTC, 1); err == nil {
		t.Fatalf("an invalid --since must be rejected")
	}
}
