package migrate

import (
	"strings"
	"testing"
)

func migrateWith(t *testing.T, src string, opts Options) (string, *FileResult) {
	t.Helper()
	out, res, err := MigrateSourceWith("p.go", []byte(src), opts)
	if err != nil {
		t.Fatal(err)
	}
	return string(out), res
}

// OnCheckExit returning the result of a local closure or a package function (shapes of two retest jobs).
func TestOnCheckExitHelpers(t *testing.T) {
	out, res := migrateOnce(t, `package p

import (
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
)

type cfg struct{ roi float64 }

func decl(s *strat.StratJob, c *cfg) *strat.TradeStrat {
	return &strat.TradeStrat{
		Name: "x",
		OnCheckExit: func(s *strat.StratJob, od *ormo.InOutOrder) *strat.ExitReq {
			exit := func(tag string) *strat.ExitReq { return &strat.ExitReq{Tag: tag} }
			if c.roi > 1 {
				return exit("roi")
			}
			if c.roi < 0 {
				return &strat.ExitReq{Tag: "sl"}
			}
			return helper(s, od, c)
		},
	}
}

func helper(s *strat.StratJob, od *ormo.InOutOrder, c *cfg) *strat.ExitReq {
	if c.roi == 0 {
		return nil
	}
	return &strat.ExitReq{Tag: "helper"}
}
`)
	wantAll(t, string(out), "exit := func(tag string) []strat.Opt { return []strat.Opt{strat.Tag(tag)} }",
		`return []strat.Opt{strat.Tag("sl")}`, "func helper(s *strat.StratJob, od *ormo.InOutOrder, c *cfg) []strat.Opt {",
		`return []strat.Opt{strat.Tag("helper")}`, "od *ormo.InOutOrder) []strat.Opt {")
	if len(res.Skipped) != 0 {
		t.Errorf("skipped: %+v", res.Skipped)
	}
	// a helper that is also used elsewhere stays manual and is not half converted
	out2, res2 := migrateOnce(t, `package p

import (
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
)

var _ = &strat.TradeStrat{OnCheckExit: func(s *strat.StratJob, od *ormo.InOutOrder) *strat.ExitReq { return helper() }}

func helper() *strat.ExitReq { return &strat.ExitReq{Tag: "h"} }

func other() { _ = helper() }
`)
	if len(res2.Skipped) != 1 || strings.Contains(string(out2), "[]strat.Opt") {
		t.Errorf("shared helper: %+v\n%s", res2.Skipped, out2)
	}
}

// EnteredNum becomes a generated counting helper; ExgStopLoss/ExgTakeProfit = false become Spec flags.
func TestEnteredNumAndLocalFlags(t *testing.T) {
	out, res := migrateOnce(t, `package p

import "github.com/banbox/banbot/strat"

var _ = &strat.TradeStrat{
	Name:        "x",
	WarmupNum:   10,
	OnStartUp:   func(s *strat.StratJob) { s.ExgStopLoss = false; s.ExgTakeProfit = false },
	OnBar: func(s *strat.StratJob) {
		if s.EnteredNum > 0 || s.EnteredNum == 0 {
			return
		}
		if s.More == nil {
			s.ExgStopLoss = false
		}
	},
}
`)
	wantAll(t, string(out), "LocalStopLoss:", "LocalTakeProfit:", "if enteredNum(s) > 0 || enteredNum(s) == 0 {",
		"func enteredNum(s *strat.StratJob) int {", "od.Enter != nil && od.Enter.Filled > 0")
	if strings.Count(string(out), "func enteredNum") != 1 || strings.Contains(string(out), "ExgStopLoss") || strings.Contains(string(out), "ExgTakeProfit") {
		t.Errorf("helper once, no Exg writes left:\n%s", out)
	}
	_ = res
}

// GetStakeAmount is a manual site until the run's stake_amount is given.
func TestStakeAmountOption(t *testing.T) {
	const src = `package p

import "github.com/banbox/banbot/strat"

func f(s *strat.StratJob) float64 { return s.Strat.GetStakeAmount(s) + s.GetStakeAmount() }
`
	_, res := migrateWith(t, src, Options{})
	if len(res.Skipped) != 2 {
		t.Fatalf("without the option both calls are manual: %+v", res.Skipped)
	}
	out, res := migrateWith(t, src, Options{StakeAmount: 200})
	if len(res.Skipped) != 0 || strings.Count(out, "200.0 /* config stake_amount") != 2 {
		t.Fatalf("with the option: %+v\n%s", res.Skipped, out)
	}
	out, _ = migrateWith(t, src, Options{StakeAmount: 12.5})
	if !strings.Contains(out, "12.5 /* config stake_amount") {
		t.Fatalf("fractional stake:\n%s", out)
	}
}

// OpeningRangeWithOpts and its options type move to the kit package.
func TestOpeningRangeWithOpts(t *testing.T) {
	out, _ := migrateOnce(t, `package p

import "github.com/banbox/banbot/strat"

func f(s *strat.StratJob) {
	orb := s.OpeningRangeWithOpts(810, 5, strat.OpeningRangeOptions{AllowSingleBarFallback: true})
	_ = orb
}
`)
	wantAll(t, string(out), "kit.OpeningRangeWithOpts(s, 810, 5, kit.OpeningRangeOptions{AllowSingleBarFallback: true})", `"github.com/banbox/banbot/strat/kit"`)
}

// A local variable named like a package the rewrite imports makes the import carry an alias.
func TestImportAliasAgainstLocalName(t *testing.T) {
	out, _ := migrateOnce(t, `package p

import (
	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/strat"
)

func f(s *strat.StratJob) {
	orders := s.GetOrders(0)
	_ = orders
	biz.ProcessJobOrders(s)
}
`)
	wantAll(t, string(out), `orderspkg "github.com/banbox/banbot/biz/orders"`, "orderspkg.ProcessJobOrders(s)")
}

// e.MarketType == s.Symbol.Market compares the environment market type with the job's.
func TestMarketTypeComparison(t *testing.T) {
	out, _ := migrateOnce(t, `package p

import (
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banbot/ta"
)

func f(s *strat.StratJob, e *ta.BarEnv) bool { return e.Symbol == s.Symbol.Symbol && e.MarketType == s.Symbol.Market }
`)
	wantAll(t, string(out), "e.MarketType == s.Env.MarketType", "s.Ins.Symbol")
}

// A request whose side is assigned later, trailing-stop fields set apart, and one declaration per branch.
func TestEnterRequestSideAndTrailMirrors(t *testing.T) {
	out, res := migrateOnce(t, `package p

import "github.com/banbox/banbot/strat"

func f(s *strat.StratJob, dir int, a, b float64, pct float64) {
	if dir > 0 {
		req := &strat.EnterReq{Tag: "up", LegalCost: a}
		_ = s.OpenOrder(req)
		return
	}
	req := &strat.EnterReq{Tag: "dn"}
	if dir < 0 {
		req.Short = true
	}
	req.CallbackPct = pct
	if b > 0 {
		req.ActivationPrice = b
	}
	_ = s.OpenOrder(req)
}
`)
	if len(res.Skipped) != 0 {
		t.Fatalf("skipped %+v\n%s", res.Skipped, out)
	}
	wantAll(t, string(out), "enterShort = true", "enterSide = strat.Short", "s.Enter(enterSide, ", "strat.Trail(reqActivation, reqCallback)",
		"s.Enter(strat.Long, enterOpts", "strat.Notional(a)")
}
