package live

import (
	"fmt"
	"reflect"
	"sync"
	"testing"

	exgmarket "github.com/banbox/banbot/exg/market"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banbot/strat/engine"

	"github.com/banbox/banbot/biz"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banbot/web/live/common"
	"github.com/banbox/banexg"
	ta "github.com/banbox/banta"
	"github.com/gofiber/fiber/v2"
	"github.com/valyala/fasthttp"
)

const strategyStatusTestClose = int64(1_800_000_000_000)

func strategyStatusTestHandlers(fullDay, noHoliday bool) *apiHandlers {
	markets := exgmarket.MarketsOf(&banexg.Exchange{ExgInfo: &banexg.ExgInfo{ID: "status", FullDay: fullDay, NoHoliday: noHoliday}})
	symbols := ormCatalog.NewCatalogForVenue("status")
	symbols.BindMarkets(markets)
	return newAPIHandlers(&biz.RuntimeDeps{
		Env:        &rtenv.Env{Markets: markets, Symbols: symbols},
		Strategies: engine.NewState()})
}

// testKey is the job key of a pair of the handler's catalog (venue "status", or the instrument of a job
// registry without a catalog).
func (h *apiHandlers) testKey(pair, tf string) strat.EnvKey {
	if h.Deps.Symbols == nil {
		h.Deps.Symbols = ormCatalog.NewCatalogForVenue("status")
	}
	return testJobKey(h.Deps.Symbols, "status", pair, tf)
}

// statusJobAt is a job whose last bar ended at ms.
func statusJobAt(ms int64) *strat.StratJob {
	job := &strat.StratJob{}
	engine.Of(job).SetLastBarEndMS(ms)
	return job
}

func TestStrategyStatusHysteresis(t *testing.T) {
	h := strategyStatusTestHandlers(true, true)
	last := strategyStatusTestClose + 7_000
	primary, secondary, otherAccount := statusJobAt(last), statusJobAt(last+60_000), statusJobAt(last+60_000)
	h.Deps.Strategies.SetJobMap("acc", h.testKey("BTC_USD", "1m"), map[string]*strat.StratJob{"z": secondary, "a": primary})
	h.Deps.Strategies.SetJobMap("other", h.testKey("BTC_USD", "1m"), map[string]*strat.StratJob{"a": otherAccount})
	h.Deps.Strategies.SetJobMap("acc", h.testKey("BTC_USD", "5m"), map[string]*strat.StratJob{"a": statusJobAt(last)})
	h.Deps.Strategies.SetJobMap("acc", h.testKey("AAA", "1m"), map[string]*strat.StratJob{"first": {}})
	check := func(now int64, want ...common.StrategyJobStatus) {
		t.Helper()
		if got := h.ReadStrategyStatus("acc", now); !reflect.DeepEqual(got, want) {
			t.Fatalf("status at %d = %+v, want %+v", now, got, want)
		}
	}
	initial := common.StrategyJobStatus{Pair: "AAA", TF: "1m", Strategy: "first", State: "unknown"}
	a := common.StrategyJobStatus{Pair: "BTC_USD", TF: "1m", Strategy: "a", LastBarMS: last, ExpectedBarMS: last + 60_000, State: "normal"}
	z := common.StrategyJobStatus{Pair: "BTC_USD", TF: "1m", Strategy: "z", LastBarMS: last + 60_000, ExpectedBarMS: last + 120_000, State: "normal"}
	slow := common.StrategyJobStatus{Pair: "BTC_USD", TF: "5m", Strategy: "a", LastBarMS: last, ExpectedBarMS: last + 300_000, State: "normal"}
	check(last+119_999, initial, a, z, slow)
	a.State = "stalled"
	check(last+120_000, initial, a, z, slow)
	if got := h.ReadStrategyStatus("other", last+120_000); len(got) != 1 || got[0].State != "normal" {
		t.Fatalf("other account status = %+v", got)
	}
	engine.Of(primary).SetLastBarEndMS(last + 60_000)
	a.LastBarMS, a.ExpectedBarMS = last+60_000, last+120_000
	check(last+120_001, initial, a, z, slow)
	engine.Of(primary).SetLastBarEndMS(last + 120_000)
	a.LastBarMS, a.ExpectedBarMS, a.State = last+120_000, last+180_000, "normal"
	check(last+120_001, initial, a, z, slow)
	z.State = "stalled"
	check(last+239_999, initial, a, z, slow)
}

func TestStrategyStatusCalendarAndJobReplacement(t *testing.T) {
	last := strategyStatusTestClose
	for _, h := range []*apiHandlers{strategyStatusTestHandlers(false, true), strategyStatusTestHandlers(true, false), newAPIHandlers(&biz.RuntimeDeps{
		Env:        &rtenv.Env{},
		Strategies: engine.NewState()})} {
		h.Deps.Strategies.SetJobMap("acc", h.testKey("ABC", "1m"), map[string]*strat.StratJob{"trend": statusJobAt(last)})
		got := h.ReadStrategyStatus("acc", last+7*86_400_000)
		if got[0].LastBarMS != last || got[0].ExpectedBarMS != 0 || got[0].State != "unknown" {
			t.Fatalf("calendar-dependent status = %+v", got)
		}
	}

	h := strategyStatusTestHandlers(true, true)
	h.Deps.Strategies.SetJobMap("acc", h.testKey("ABC", "1s"), map[string]*strat.StratJob{"trend": statusJobAt(last)})
	if got := h.ReadStrategyStatus("acc", last+15_999); got[0].State != "normal" {
		t.Fatalf("status before minimum grace = %+v", got)
	}
	if got := h.ReadStrategyStatus("acc", last+16_000); got[0].State != "stalled" {
		t.Fatalf("status at minimum grace = %+v", got)
	}
	h.Deps.Strategies.SetJobMap("acc", h.testKey("ABC", "1s"), map[string]*strat.StratJob{"trend": statusJobAt(last + 1_000)})
	if got := h.ReadStrategyStatus("acc", last+16_000); got[0].State != "normal" || len(h.StrategyStatus.Stalled) != 0 {
		t.Fatalf("replacement inherited stall: %+v", got)
	}
	h.Deps.Strategies = nil
	if got := h.ReadStrategyStatus("acc", last); got == nil || len(got) != 0 {
		t.Fatalf("status with no strategy registry = %+v", got)
	}
}

func TestStrategyStatusConcurrentInitBar(t *testing.T) {
	h := strategyStatusTestHandlers(true, true)
	job := &strat.StratJob{Env: &ta.BarEnv{}}
	engine.Of(job).SetWarmUp(true)
	h.Deps.Strategies.SetJobMap("acc", h.testKey("ABC", "1m"), map[string]*strat.StratJob{"trend": job})
	const period = 60_000
	const barCount = 1_000
	const finalBar = strategyStatusTestClose + barCount*period
	var wg sync.WaitGroup
	wg.Go(func() {
		for i := int64(1); i <= barCount; i++ {
			job.Env.TimeStop = strategyStatusTestClose + i*period
			engine.Of(job).Eng().InitBar(nil)
		}
	})
	for range barCount {
		row := h.ReadStrategyStatus("acc", finalBar)[0]
		if row.LastBarMS > 0 && row.ExpectedBarMS != row.LastBarMS+period {
			t.Errorf("inconsistent bar timestamps: %+v", row)
			break
		}
	}
	wg.Wait()
	row := h.ReadStrategyStatus("acc", finalBar)[0]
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
				h.Deps.Strategies.SetJobMap("acc", h.testKey(fmt.Sprintf("P%04d", i), "1m"), map[string]*strat.StratJob{"trend": statusJobAt(last)})
			}
			app := fiber.New()
			app.Get("/strategy_status", func(c *fiber.Ctx) error {
				return c.JSON(h.ReadStrategyStatus("acc", strategyStatusTestClose))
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
