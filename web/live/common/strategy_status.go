package common

import (
	"cmp"
	"math"
	"slices"
	"strings"
	"sync"

	exgmarket "github.com/banbox/banbot/exg/market"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banbot/strat/engine"
	"github.com/banbox/banexg/utils"
)

type StrategyJobStatus struct {
	Pair          string `json:"pair"`
	TF            string `json:"tf"`
	Strategy      string `json:"strategy"`
	LastBarMS     int64  `json:"last_bar_ms"`
	ExpectedBarMS int64  `json:"expected_bar_ms"`
	State         string `json:"state"`
}

type strategyStatusKey struct {
	account, environment, strategy string
}

// strategyStatusTracker remembers stalled jobs only. An account refresh drops
// jobs removed or replaced by rotation.
type strategyStatusTracker struct {
	mu      sync.Mutex
	Stalled map[strategyStatusKey]*strat.StratJob
}

func (h *Core) ReadStrategyStatus(account string, nowMS int64) []StrategyJobStatus {
	tracker := &h.StrategyStatus
	tracker.mu.Lock()
	defer tracker.mu.Unlock()

	jobs := h.Jobs(account)
	for key, job := range tracker.Stalled {
		if key.account == account && jobs[key.environment][key.strategy] != job {
			delete(tracker.Stalled, key)
		}
	}
	rows := make([]StrategyJobStatus, 0, len(jobs))
	// a market trades continuously when its data venue reports a full day and no holidays
	continuousOf := make(map[*exgmarket.MarketCtx]bool)
	isContinuous := func(pair string) bool {
		market := h.SymbolMarket(pair)
		if market == nil || market.DataExchange() == nil {
			return false
		}
		res, ok := continuousOf[market]
		if !ok {
			if info := market.DataExchange().Info(); info != nil {
				res = info.FullDay && info.NoHoliday
			}
			continuousOf[market] = res
		}
		return res
	}
	for environment, members := range jobs {
		separator := strings.LastIndexByte(environment, '_')
		if separator <= 0 || separator == len(environment)-1 {
			continue
		}
		pair, tf := environment[:separator], environment[separator+1:]
		var period int64
		if isContinuous(pair) {
			if secs, err := utils.TFToSecSafe(tf); err == nil && secs > 0 && int64(secs) <= math.MaxInt64/1000 {
				period = int64(secs) * 1000
			}
		}
		for name, job := range members {
			if job == nil {
				continue
			}
			row := StrategyJobStatus{Pair: pair, TF: tf, Strategy: name, LastBarMS: engine.Of(job).LastBarEndMS(), State: "unknown"}
			key := strategyStatusKey{account, environment, name}
			if period > 0 && row.LastBarMS > 0 && row.LastBarMS <= math.MaxInt64-period {
				row.ExpectedBarMS = row.LastBarMS + period
				if row.LastBarMS <= nowMS {
					row.State = tracker.barState(key, job, nowMS-row.ExpectedBarMS, period)
				}
			}
			rows = append(rows, row)
		}
	}
	slices.SortFunc(rows, func(a, b StrategyJobStatus) int {
		return cmp.Or(cmp.Compare(a.Pair, b.Pair), cmp.Compare(a.TF, b.TF), cmp.Compare(a.Strategy, b.Strategy))
	})
	return rows
}

func (s *strategyStatusTracker) barState(key strategyStatusKey, job *strat.StratJob, overdueMS, period int64) string {
	if overdueMS < 0 {
		delete(s.Stalled, key)
		return "normal"
	}
	// Allow a missed close to arrive late, then require catch-up to clear a stall.
	if s.Stalled[key] == job || overdueMS >= max(15_000, period) {
		if s.Stalled == nil {
			s.Stalled = make(map[strategyStatusKey]*strat.StratJob)
		}
		s.Stalled[key] = job
		return "stalled"
	}
	return "normal"
}
