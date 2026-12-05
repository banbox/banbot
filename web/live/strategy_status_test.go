package live

import (
	"fmt"
	"reflect"
	"sync"
	"testing"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg"
	ta "github.com/banbox/banta"
	"github.com/gofiber/fiber/v2"
	"github.com/valyala/fasthttp"
)

const strategyStatusTestClose = int64(1_800_000_000_000)

func strategyStatusTestHandlers(fullDay, noHoliday bool) *apiHandlers {
	return &apiHandlers{deps: &biz.RuntimeDeps{
		Strategies: strat.NewState(),
		Exchange:   &banexg.Exchange{ExgInfo: &banexg.ExgInfo{FullDay: fullDay, NoHoliday: noHoliday}},
	}}
}

func TestStrategyStatusHysteresis(t *testing.T) {
	h := strategyStatusTestHandlers(true, true)
	last := strategyStatusTestClose + 7_000
	primary := &strat.StratJob{LastBarMS: last}
	secondary := &strat.StratJob{LastBarMS: last + 60_000}
	otherAccount := &strat.StratJob{LastBarMS: last + 60_000}
	h.deps.Strategies.SetJobMap("acc", "BTC_USD_1m", map[string]*strat.StratJob{"z": secondary, "a": primary})
	h.deps.Strategies.SetJobMap("other", "BTC_USD_1m", map[string]*strat.StratJob{"a": otherAccount})
	h.deps.Strategies.SetJobMap("acc", "BTC_USD_5m", map[string]*strat.StratJob{"a": {LastBarMS: last}})
	h.deps.Strategies.SetJobMap("acc", "AAA_1m", map[string]*strat.StratJob{"first": {}})
	check := func(now int64, want ...strategyJobStatus) {
		t.Helper()
		if got := h.readStrategyStatus("acc", now); !reflect.DeepEqual(got, want) {
			t.Fatalf("status at %d = %+v, want %+v", now, got, want)
		}
	}
	initial := strategyJobStatus{Pair: "AAA", TF: "1m", Strategy: "first", State: "unknown"}
	a := strategyJobStatus{Pair: "BTC_USD", TF: "1m", Strategy: "a", LastBarMS: last, ExpectedBarMS: last + 60_000, State: "normal"}
	z := strategyJobStatus{Pair: "BTC_USD", TF: "1m", Strategy: "z", LastBarMS: last + 60_000, ExpectedBarMS: last + 120_000, State: "normal"}
	slow := strategyJobStatus{Pair: "BTC_USD", TF: "5m", Strategy: "a", LastBarMS: last, ExpectedBarMS: last + 300_000, State: "normal"}
	check(last+119_999, initial, a, z, slow)
	a.State = "stalled"
	check(last+120_000, initial, a, z, slow)
	if got := h.readStrategyStatus("other", last+120_000); len(got) != 1 || got[0].State != "normal" {
		t.Fatalf("other account status = %+v", got)
	}
	primary.LastBarMS = last + 60_000
	a.LastBarMS, a.ExpectedBarMS = last+60_000, last+120_000
	check(last+120_001, initial, a, z, slow)
	primary.LastBarMS = last + 120_000
	a.LastBarMS, a.ExpectedBarMS, a.State = last+120_000, last+180_000, "normal"
	check(last+120_001, initial, a, z, slow)
	z.State = "stalled"
	check(last+239_999, initial, a, z, slow)
}

func TestStrategyStatusCalendarAndJobReplacement(t *testing.T) {
	last := strategyStatusTestClose
	for _, h := range []*apiHandlers{strategyStatusTestHandlers(false, true), strategyStatusTestHandlers(true, false), {deps: &biz.RuntimeDeps{Strategies: strat.NewState()}}} {
		h.deps.Strategies.SetJobMap("acc", "ABC_1m", map[string]*strat.StratJob{"trend": {LastBarMS: last}})
		got := h.readStrategyStatus("acc", last+7*86_400_000)
		if got[0].LastBarMS != last || got[0].ExpectedBarMS != 0 || got[0].State != "unknown" {
			t.Fatalf("calendar-dependent status = %+v", got)
		}
	}

	h := strategyStatusTestHandlers(true, true)
	h.deps.Strategies.SetJobMap("acc", "ABC_1s", map[string]*strat.StratJob{"trend": {LastBarMS: last}})
	if got := h.readStrategyStatus("acc", last+15_999); got[0].State != "normal" {
		t.Fatalf("status before minimum grace = %+v", got)
	}
	if got := h.readStrategyStatus("acc", last+16_000); got[0].State != "stalled" {
		t.Fatalf("status at minimum grace = %+v", got)
	}
	h.deps.Strategies.SetJobMap("acc", "ABC_1s", map[string]*strat.StratJob{"trend": {LastBarMS: last + 1_000}})
	if got := h.readStrategyStatus("acc", last+16_000); got[0].State != "normal" || len(h.strategyStatus.stalled) != 0 {
		t.Fatalf("replacement inherited stall: %+v", got)
	}
	h.deps.Strategies = nil
	if got := h.readStrategyStatus("acc", last); got == nil || len(got) != 0 {
		t.Fatalf("status with no strategy registry = %+v", got)
	}
}

func TestStrategyStatusConcurrentInitBar(t *testing.T) {
	h := strategyStatusTestHandlers(true, true)
	job := &strat.StratJob{Env: &ta.BarEnv{}, IsWarmUp: true}
	h.deps.Strategies.SetJobMap("acc", "ABC_1m", map[string]*strat.StratJob{"trend": job})
	const period = 60_000
	const barCount = 1_000
	const finalBar = strategyStatusTestClose + barCount*period
	var wg sync.WaitGroup
	wg.Go(func() {
		for i := int64(1); i <= barCount; i++ {
			job.Env.TimeStop = strategyStatusTestClose + i*period
			job.InitBar(nil)
		}
	})
	for range barCount {
		row := h.readStrategyStatus("acc", finalBar)[0]
		if row.LastBarMS > 0 && row.ExpectedBarMS != row.LastBarMS+period {
			t.Errorf("inconsistent bar timestamps: %+v", row)
			break
		}
	}
	wg.Wait()
	row := h.readStrategyStatus("acc", finalBar)[0]
	if row.LastBarMS != finalBar || row.ExpectedBarMS != finalBar+period || row.State != "normal" {
		t.Fatalf("status after final bar = %+v", row)
	}
}

func BenchmarkStrategyStatusRequest(b *testing.B) {
	for _, count := range []int{10, 100, 1000} {
		b.Run(fmt.Sprintf("%d_jobs", count), func(b *testing.B) {
			h := strategyStatusTestHandlers(true, true)
			for i := range count {
				last := strategyStatusTestClose - int64(i%2)*120_000
				h.deps.Strategies.SetJobMap("acc", fmt.Sprintf("P%04d_1m", i), map[string]*strat.StratJob{"trend": {LastBarMS: last}})
			}
			app := fiber.New()
			app.Get("/strategy_status", func(c *fiber.Ctx) error {
				return c.JSON(h.readStrategyStatus("acc", strategyStatusTestClose))
			})
			handle := app.Handler()
			ctx := &fasthttp.RequestCtx{}
			ctx.Request.SetRequestURI("/strategy_status")
			handle(ctx)
			if ctx.Response.StatusCode() != fiber.StatusOK {
				b.Fatalf("request status = %d", ctx.Response.StatusCode())
			}
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				handle(ctx)
			}
		})
	}
}
