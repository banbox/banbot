package engine

import (
	"fmt"
	"sync"
	"testing"

	"github.com/banbox/banbot/strat"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg"
	ta "github.com/banbox/banta"
)

// Concurrency contract: every callback of one job runs on one goroutine at a time and different jobs run in
// parallel (ParallelOnBar). The jobs here share one TradeStrat (as jobs of one strategy do) and one State, so
// under `go test -race` any per-job data that is accidentally shared (the reused DataEvent, More, the order
// queues) or any mutation of the shared definition shows up as a race.
func TestJobsRunInParallelWithoutSharingState(t *testing.T) {
	const jobsNum, bars = 16, 300
	state := NewState()
	shared := &strat.TradeStrat{
		Spec: strat.Spec{Name: "parallel"},
		Handlers: strat.Handlers{
			OnDataSubs: func(s *strat.StratJob) []*strat.DataSub { return []*strat.DataSub{s.Feeds().Ws(strat.WsTrade, "")} },
			OnBar: func(s *strat.StratJob) {
				n, _ := s.More.(int)
				s.More = n + 1
				if s.Env.Close.Len() > 0 {
					_ = ta.SMA(s.Env.Close, 5)
				}
				_ = s.Facts().Rules()
				_ = s.Wallet().Equity()
				_ = s.Position(1, "")
			},
			OnData: func(s *strat.StratJob, ev *strat.DataEvent) {
				if ev.Symbol != s.Ins {
					panic(fmt.Sprintf("%s received the event of %s", s.Ins.Symbol, ev.Symbol.Symbol))
				}
				n, _ := s.More.(int)
				s.More = n + 1000
			},
		},
	}
	jobs := make([]*strat.StratJob, jobsNum)
	for i := range jobs {
		ins := &orm.Instrument{ID: int32(i + 1), Symbol: fmt.Sprintf("P%d/USDT", i)}
		env, err := ta.NewBarEnv("fixture", "linear", ins.Symbol, "1h")
		if err != nil {
			t.Fatal(err)
		}
		env.MaxCache = 512
		jobs[i] = &strat.StratJob{Ins: ins, Env: env, TimeFrame: "1h", Strat: shared, DataHub: strat.NewDataHub(512),
			TPMaxs: map[int64]float64{}, CloseLong: true, CloseShort: true, Account: "default"}
		Of(jobs[i]).BindRuntimeState(state, nil, nil)
	}
	const hour int64 = 3600000
	var wg sync.WaitGroup
	for _, job := range jobs {
		wg.Add(1)
		go func(job *strat.StratJob) {
			defer wg.Done()
			for bar := 1; bar <= bars; bar++ {
				at := int64(bar) * hour
				price := 100 + float64(bar%9)
				if err := job.Env.OnBar(at, price, price+1, price-1, price, 10, 0, 0, 0); err != nil {
					panic(err)
				}
				Of(job).Eng().DeliverMain(nil)
				Of(job).OnWsTrades(job.Ins.Symbol, []*banexg.Trade{{Price: price}})
			}
		}(job)
	}
	wg.Wait()
	for _, job := range jobs {
		if got, want := job.More.(int), bars*1001; got != want {
			t.Fatalf("%s handled %d, want %d", job.Ins.Symbol, got, want)
		}
	}
}
