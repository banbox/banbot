package migrate

import (
	"strings"
	"testing"
)

// A request variable with a non-literal side, conditional assignments, reads of its fields, a trailing stop
// pair and several OpenOrder calls (shapes taken from retracement / straddle / trail-stop strategies).
func TestEnterRequestVariableForms(t *testing.T) {
	out, res := migrateOnce(t, `package p

import (
	"math"

	"github.com/banbox/banbot/strat"
)

func retrace(s *strat.StratJob, trend, peak, price, sl, tp, risk, extra float64) {
	req := &strat.EnterReq{
		Tag:           "retrace",
		Short:         trend < 0,
		StopLossVal:   sl,
		TakeProfitVal: tp,
		RiskRate:      risk,
		Log:           true,
	}
	if extra > 0 {
		if req.Short {
			req.Limit = math.Max(peak+extra, price)
		} else {
			req.Limit = math.Min(peak-extra, price)
		}
		if req.Limit <= 0 {
			return
		}
	}
	if s.OpenOrder(req) == nil {
		trend = 0
	}
}

func trail(s *strat.StratJob, on bool, c, off, pct float64) {
	req := &strat.EnterReq{Tag: "ss_long"}
	if on {
		if pct >= 0.05 {
			req.ActivationPrice = c * (1 + off)
			req.CallbackPct = pct
		}
	}
	_ = s.OpenOrder(req)
}

func twoCalls(s *strat.StratJob, kind int, px float64, n int) {
	req := &strat.EnterReq{Amount: 1}
	if kind == 0 {
		req.Tag = "buy_STOP"
		req.Stop = px
	} else {
		req.Tag = "buy_LIMIT"
		req.Limit = px
	}
	if n == 0 {
		_ = s.OpenOrder(req)
		return
	}
	_ = s.OpenOrder(req)
}
`)
	if len(res.Skipped) != 0 {
		t.Fatalf("skipped: %+v\n%s", res.Skipped, out)
	}
	text := string(out)
	wantAll(t, text,
		"enterShort := trend < 0", "enterSide := strat.Long", "enterSide = strat.Short",
		"strat.StopLossDist(sl)", "strat.TakeProfitDist(tp)", "strat.Risk(risk)",
		"reqLimit = math.Max(peak+extra, price)", "strat.Limit(reqLimit)", "if enterShort {", "if reqLimit <= 0 {",
		"s.Enter(enterSide, enterOpts...) == nil")
	if strings.Contains(text, "strat.Quiet()}") && strings.Contains(text, `strat.Tag("retrace"), strat.StopLossDist(sl), strat.TakeProfitDist(tp), strat.Risk(risk), strat.Quiet()`) {
		t.Errorf("Log: true must not add Quiet:\n%s", text)
	}
	wantAll(t, text, "strat.Trail(c*(1+off), pct)")
	wantAll(t, text, "strat.Stop(px)", "strat.Limit(px)")
	if strings.Count(text, "s.Enter(strat.Long, ") < 3 {
		t.Errorf("both calls of twoCalls must be rewritten:\n%s", text)
	}
}

// A request that escapes (passed on) or whose field is set from itself stays manual.
func TestEnterRequestVariableStaysManual(t *testing.T) {
	_, res := migrateOnce(t, `package p

import "github.com/banbox/banbot/strat"

func escape(s *strat.StratJob) {
	req := &strat.EnterReq{Tag: "x"}
	keep(req)
	_ = s.OpenOrder(req)
}

func selfRef(s *strat.StratJob) {
	req := &strat.EnterReq{Tag: "x", Limit: 5}
	req.Limit = req.Limit * 2
	_ = s.OpenOrder(req)
}

func keep(r *strat.EnterReq) {}
`)
	if len(res.Skipped) != 2 {
		t.Errorf("want both sites manual, got %+v", res.Skipped)
	}
}
