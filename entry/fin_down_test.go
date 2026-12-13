package entry

import (
	"bytes"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/orm/fin"
)

func TestFinDownCommandIsRegistered(t *testing.T) {
	for _, name := range []string{"fin-down", "sync-fin"} {
		root := NewRootCommand()
		var output bytes.Buffer
		root.SetOut(&output)
		root.SetErr(&output)
		root.SetArgs([]string{"series", name, "--help"})
		if err := root.Execute(); err != nil {
			t.Fatalf("%s help: %v", name, err)
		}
		help := output.String()
		for _, want := range []string{"banbot series fin-down", "--statements", "--since", "--force", "--pairs", "--config"} {
			if !strings.Contains(help, want) {
				t.Fatalf("%s help lacks %q:\n%s", name, want, help)
			}
		}
	}
}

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
