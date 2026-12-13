package goods

import (
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/download"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"

	utils2 "github.com/banbox/banexg/utils"
	"go.uber.org/zap"
)

// TradedFilterName is the registry name of TradedFilter.
const TradedFilterName = "TradedFilter"

// TradedFilter keeps the instruments that traded in the last completed session before the evaluation time T. It
// reads only what every bar family stores, the bars themselves: the latest bar of `timeframe` that ended at or
// before T, per instrument. Instruments sharing a trading calendar are compared with each other: the last
// session is the latest bar start among those with a traded volume, and an instrument is kept when its own
// latest bar is that bar and its volume is above zero. An instrument without a bar, with an older bar (it did
// not trade while its peers did) or with a zero-volume bar is dropped.
//
// It says "did not trade last session", which covers a suspension that has already lasted a session. Bars do
// not carry a suspension flag, so a suspension that starts at T is only known from the flag:suspended
// membership group (MembershipFilter). An instrument alone on its calendar has no peer to be compared with and
// is kept whenever it has a traded bar.
//
// Outside a back-test the instrument master's current status is also applied: a suspended instrument is
// dropped. The master holds the current status only, so it is not used for a historical T.
//
//   - name: TradedFilter
//     timeframe: 1d   # a timeframe in which every traded instrument has a bar per session
type TradedFilter struct {
	BaseFilter
	Timeframe string `yaml:"timeframe" mapstructure:"timeframe,omitempty"`
}

func init() {
	RegisterFilter(TradedFilterName, func(base BaseFilter) IFilter {
		return &TradedFilter{BaseFilter: base}
	})
}

// Validate checks the configuration when the filter is created.
func (f *TradedFilter) Validate() *errs.Error {
	if f.Timeframe == "" {
		return nil
	}
	if secs, err := utils2.TFToSecSafe(f.Timeframe); err != nil || secs <= 0 {
		return errs.NewMsg(core.ErrBadConfig, "%s: bad timeframe %q", f.Name, f.Timeframe)
	}
	return nil
}

func (f *TradedFilter) Filter(pairs []string, timeMS int64) ([]string, *errs.Error) {
	return nil, errNeedRuntime(f.Name)
}

// lastBar is the latest bar of an instrument before the evaluation time.
type lastBar struct {
	timeMS int64
	volume float64
	calID  string
}

// tradedLastSession returns the pairs, in input order, whose latest bar is the latest traded bar of their
// calendar and has a volume above zero.
func tradedLastSession(pairs []string, bars map[string]lastBar) []string {
	latest := make(map[string]int64)
	for _, bar := range bars {
		if bar.volume > 0 && bar.timeMS > latest[bar.calID] {
			latest[bar.calID] = bar.timeMS
		}
	}
	res := make([]string, 0, len(pairs))
	for _, pair := range pairs {
		bar, ok := bars[pair]
		if ok && bar.volume > 0 && bar.timeMS == latest[bar.calID] {
			res = append(res, pair)
		}
	}
	return res
}

func (f *TradedFilter) FilterRuntime(deps *RuntimeDeps, pairs []string, timeMS int64) ([]string, *errs.Error) {
	if deps == nil {
		return nil, errNeedRuntime(f.Name)
	}
	if err := f.Validate(); err != nil {
		return nil, err
	}
	if deps.Exchange == nil {
		return nil, errs.NewMsg(core.ErrExgNotInit, "runtime exchange is required for %s", f.Name)
	}
	tMS, err := deps.evalTime(f.Name, timeMS)
	if err != nil {
		return nil, err
	}
	if len(pairs) == 0 {
		return pairs, nil
	}
	timeframe := f.Timeframe
	if timeframe == "" {
		timeframe = "1d"
	}
	useStatus := !deps.backTest()
	calOf := make(map[string]string, len(pairs))
	suspended := make(map[string]bool)
	for _, pair := range pairs {
		ins, insErr := deps.instrument(pair)
		if insErr != nil {
			return nil, insErr
		}
		calOf[pair] = ins.CalendarID
		if useStatus && ins.Status == banexg.StatusSuspended {
			suspended[pair] = true
		}
	}
	bars := make(map[string]lastBar, len(pairs))
	handle := func(pair string, _ string, arr []*banexg.Kline, _ []*orm.AdjInfo) {
		if len(arr) == 0 || suspended[pair] {
			return
		}
		last := arr[len(arr)-1]
		bars[pair] = lastBar{timeMS: last.Time, volume: last.Volume, calID: calOf[pair]}
	}
	options := storage.NewKlineRuntimeOptions(deps.Core, deps.ConfigView(), runtimeFilterNow(deps, tMS), deps.Storage)
	if err = download.FastBulkOHLCVWithSymbolStateAndOptions(deps.Symbols, deps.Exchange, pairs, timeframe, 0, tMS, 1,
		handle, options); err != nil {
		return nil, err
	}
	res := tradedLastSession(pairs, bars)
	if runtimeShowLog(deps) {
		log.Info("TradedFilter", zap.String("timeframe", timeframe), zap.Int64("asof", tMS),
			zap.Int("in", len(pairs)), zap.Int("out", len(res)), zap.Int("suspended_now", len(suspended)))
	}
	return res, nil
}
