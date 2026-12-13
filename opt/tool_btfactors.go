package opt

import (
	"cmp"
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/banbox/banbot/internal/registry"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/cliui"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	exgvenue "github.com/banbox/banbot/exg/venue"
	"github.com/banbox/banbot/fsx"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/download"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"

	utils2 "github.com/banbox/banexg/utils"
	"go.uber.org/zap"
)

type FacArgs struct {
	Pairs        []*PairStat
	AvgOrderCost float64 // Avg Enter Cost for all orders
	TimeFrame    string
	TFMSecs      int64
	StartMS      int64
	EndMS        int64
	MinBack      string // 最小回顾历史周期
	MaxBack      string // 最大回顾历史周期
	Interval     string // 重新轮动的间隔
	MinBackMS    int64
	MaxBackMS    int64
	IntervalMS   int64
}

type FactorFunc func(FacArgs) ([]string, error)

var factorFuncs = registry.New[string, FactorFunc]("opt.factor")

// RegisterFactor registers a process-wide factor definition; a duplicate or empty name, or a nil function, is an error.
func RegisterFactor(name string, factor FactorFunc) error {
	if name == "" || factor == nil {
		return errors.New("factor name and function are required")
	}
	return factorFuncs.Register(name, factor)
}

// MustRegisterFactor is RegisterFactor for init-time registration; it panics on error.
func MustRegisterFactor(name string, factor FactorFunc) {
	if err := RegisterFactor(name, factor); err != nil {
		panic(err)
	}
}

// GetFactor returns a registered factor definition.
func GetFactor(name string) (FactorFunc, bool) { return factorFuncs.Lookup(name) }

// UnregisterFactor removes a process-wide factor definition.
func UnregisterFactor(name string) { _ = factorFuncs.Unregister(name) }

// SnapshotFactors returns a detached view of the factor registry.
func SnapshotFactors() map[string]FactorFunc { return factorFuncs.Snapshot() }

// BtFactorsOptions are the inputs of BtFactors.
type BtFactorsOptions struct {
	Factor   string // registered factor to test
	In       string // orders file containing all pairs
	Out      string // output directory
	MinBack  string // minimum lookback period (default 1y)
	MaxBack  string // maximum lookback period (default 2y)
	Interval string // interval between refreshes (default 4M)
	Download bool   // download missing klines
}

// BtFactors evaluates rolling factors with state owned by one
// runtime. It does not initialize, reset, or restore process-wide state.
func BtFactors(options BtFactorsOptions, deps *biz.RuntimeDeps) error {
	options.MinBack = cmp.Or(options.MinBack, "1y")
	options.MaxBack = cmp.Or(options.MaxBack, "2y")
	options.Interval = cmp.Or(options.Interval, "4M")
	reportDeps := NewReportDeps(deps)
	if err := reportDeps.validateResult(); err != nil {
		return err
	}
	if options.Out != "" {
		options.Out = reportDeps.Config.ParsePath(options.Out)
		if err := fsx.EnsureDir(options.Out, 0755); err != nil {
			return err
		}
	}
	return btFactorsWithReportDeps(&options, reportDeps)
}

func btFactorsWithReportDeps(options *BtFactorsOptions, deps *ReportDeps) error {
	if deps == nil {
		return errs.NewMsg(core.ErrBadConfig, "factor report dependencies are required")
	}
	var err *errs.Error // all assignments below receive *errs.Error; keep concrete type to avoid typed-nil
	cfg := deps.configView()
	if cfg == nil || deps.Config == nil {
		return errs.NewMsg(core.ErrBadConfig, "factor runtime config is required")
	}
	parsePath := deps.Config.ParsePath
	if cfg.TimeRange == nil {
		return errs.NewMsg(core.ErrBadConfig, "factor time range is required")
	}
	if cfg.BaseCurrency == "" {
		return errors.New("`base_currency` in yml is required")
	}
	if options.In == "" {
		return errors.New("--in is required")
	} else {
		options.In = parsePath(options.In)
	}
	facFunc, ok := GetFactor(options.Factor)
	if !ok || facFunc == nil {
		return errors.New("--factor is invalid")
	}
	var orders []*ormo.InOutOrder
	orders, err = ormo.LoadOrdersGob(options.In)
	if err != nil {
		return err
	}
	span, scanErr := scanFactorOrders(orders, cfg.TimeRange.StartMS, cfg.TimeRange.EndMS, deps)
	if scanErr != nil {
		return scanErr
	}
	if span.validOdNum == 0 {
		return errors.New("no valid orders")
	}
	tfSecs := span.tfSecs
	if tfSecs == 0 {
		tfSecs = utils2.TFToSecs("1d")
	}
	startMs, endMS := span.startMS, span.endMS
	minBackMSecs := int64(utils2.TFToSecs(options.MinBack) * 1000)
	maxBackMSecs := int64(utils2.TFToSecs(options.MaxBack) * 1000)
	intvMSecs := int64(utils2.TFToSecs(options.Interval) * 1000)
	dayMSecs := int64(utils2.TFToSecs("1d") * 1000)
	if intvMSecs < dayMSecs {
		return errors.New("interval must >= 1d")
	}
	if minBackMSecs > maxBackMSecs {
		return errors.New("min-back must <= max-back")
	}
	if minBackMSecs < intvMSecs {
		return errors.New("min-back must >= interval")
	}
	// 按interval对齐开始截止时间
	totalRangeMs := endMS - startMs
	dayNum := totalRangeMs / dayMSecs
	tfMSecs := int64(tfSecs * 1000)
	if dayNum >= 90 {
		tfMSecs = dayMSecs
	}
	if totalRangeMs < minBackMSecs+intvMSecs {
		return errors.New("order time range must > min-back + interval")
	}
	tf := utils2.SecsToTF(int(tfMSecs / 1000))
	// 下载K线
	if options.Download {
		if err = downloadFactorKlines(span.exsMap, tf, startMs, endMS, cfg, deps); err != nil {
			return err
		}
	}
	// 滚动测试因子
	testOrders, rollErr := rollFactorOrders(orders, facFunc, factorRollWindow{
		options: options, tf: tf, tfMSecs: tfMSecs, startMS: startMs, endMS: endMS,
		minBackMS: minBackMSecs, maxBackMS: maxBackMSecs, intervalMS: intvMSecs,
		avgCost: span.totalCost / float64(span.validOdNum),
	}, deps)
	if rollErr != nil {
		return rollErr
	}
	_, err = calcBtResultWithDeps(testOrders, cfg.WalletAmounts, options.Out, deps)
	if err != nil {
		return err
	}
	return nil
}

// factorOrderSpan summarises the orders fed to a factor back-test.
type factorOrderSpan struct {
	startMS, endMS int64
	tfSecs         int
	totalCost      float64
	validOdNum     int
	exsMap         map[int32]*orm.Instrument
}

// scanFactorOrders computes the order time span, largest timeframe and cost
// totals, and resolves every traded instrument. startMs/endMS are the
// defaults kept only when orders is empty (which is rejected).
func scanFactorOrders(orders []*ormo.InOutOrder, startMs, endMS int64, deps *ReportDeps) (*factorOrderSpan, error) {
	span := &factorOrderSpan{startMS: startMs, endMS: endMS, exsMap: make(map[int32]*orm.Instrument)}
	var pairMap = make(map[string]int32)
	if len(orders) == 0 {
		return nil, errors.New("orders is empty")
	}
	span.startMS = orders[0].RealEnterMS()
	span.endMS = orders[0].RealExitMS()
	for _, od := range orders {
		curStart := od.RealEnterMS()
		if curStart < span.startMS && curStart > 0 {
			span.startMS = curStart
		}
		curEnd := od.RealExitMS()
		if curEnd > span.endMS {
			span.endMS = curEnd
		}
		span.tfSecs = max(span.tfSecs, utils2.TFToSecs(od.Timeframe))
		curCost := od.EnterCost()
		if curCost > 0 {
			span.totalCost += curCost
			span.validOdNum += 1
		}
		if _, ok := pairMap[od.Symbol]; !ok {
			exs, err := deps.symbol(od.Symbol)
			if err != nil {
				return nil, err
			}
			span.exsMap[exs.ID] = exs
			pairMap[od.Symbol] = exs.ID
		}
	}
	return span, nil
}

// downloadFactorKlines bulk downloads klines for every instrument.
func downloadFactorKlines(exsMap map[int32]*orm.Instrument, tf string, startMs, endMS int64, cfg *config.Config, deps *ReportDeps) *errs.Error {
	prgTotal := 10000
	pBar := cliui.NewPrgBar(prgTotal, "BulkDown")
	progress := func(done int, total int) {
		newProgress := int64(prgTotal) * int64(done) / int64(total)
		add := newProgress - pBar.Last
		if add > 0 {
			pBar.Last = newProgress
			pBar.Add(int(add))
		}
	}
	options := storage.NewKlineRuntimeOptions(deps.Core, cfg, deps.reportNowMS(), deps.Storage)
	// every instrument is downloaded from the data venue of its own market
	venues := make(map[string]banexg.Venue)
	venueItems := make(map[string]map[int32]*orm.Instrument)
	for sid, exs := range exsMap {
		exchange := deps.dataExchange(exs)
		if exchange == nil {
			return errs.NewMsg(errs.CodeNotSupport, "%s belongs to no market of this runtime: no data venue", exs.Key())
		}
		id := exgvenue.VenueID(exchange)
		if venueItems[id] == nil {
			venues[id], venueItems[id] = exchange, make(map[int32]*orm.Instrument)
		}
		venueItems[id][sid] = exs
	}
	for _, id := range slices.Sorted(maps.Keys(venues)) {
		err := download.BulkDownOHLCVWithOptions(venues[id], venueItems[id], tf, startMs, endMS, 0, progress, options)
		if err != nil {
			return err
		}
	}
	return nil
}

// factorRollWindow carries the rolling-window parameters of a factor test.
type factorRollWindow struct {
	options              *BtFactorsOptions
	tf                   string
	tfMSecs              int64
	startMS, endMS       int64
	minBackMS, maxBackMS int64
	intervalMS           int64
	avgCost              float64
}

// rollFactorOrders slides the look-back window over the order range, lets the
// factor select pairs in each window and collects the selected pairs' orders
// of the following interval.
func rollFactorOrders(orders []*ormo.InOutOrder, facFunc FactorFunc, w factorRollWindow, deps *ReportDeps) ([]*ormo.InOutOrder, error) {
	rangeStart := w.startMS
	rangeEnd := w.startMS + w.minBackMS
	var testOrders []*ormo.InOutOrder
	for rangeEnd+w.intervalMS/5 < w.endMS {
		pairOrders, err := cutOrdersInRange(orders, rangeStart, rangeEnd, deps)
		if err != nil {
			return nil, err
		}
		pairInfos, err := calcPairStats(pairOrders, rangeStart, rangeEnd, w.tf, deps)
		if err != nil {
			return nil, err
		}
		pairs, err_ := facFunc(FacArgs{
			Pairs:        pairInfos,
			AvgOrderCost: w.avgCost,
			TimeFrame:    w.tf,
			TFMSecs:      w.tfMSecs,
			StartMS:      rangeStart,
			EndMS:        rangeEnd,
			MinBack:      w.options.MinBack,
			MinBackMS:    w.minBackMS,
			MaxBack:      w.options.MaxBack,
			MaxBackMS:    w.maxBackMS,
			Interval:     w.options.Interval,
			IntervalMS:   w.intervalMS,
		})
		if err_ != nil {
			return nil, err_
		}
		startDate := deps.dateStr(rangeStart, core.DefaultDateFmt)
		endDate := deps.dateStr(rangeEnd, core.DefaultDateFmt)
		rangeStr := fmt.Sprintf("%s-%s", startDate, endDate)
		deps.logger().Info("select pairs", zap.String("range", rangeStr), zap.Strings("arr", pairs))
		// 使用选中品种，交易interval时间段
		pairOrders, err = cutOrdersInRange(orders, rangeEnd, rangeEnd+w.intervalMS, deps)
		if err != nil {
			return nil, err
		}
		// the factor selects pair names: a name selects its instrument in every market that lists it
		for _, s := range pairs {
			for _, sid := range sortedPairSids(pairOrders) {
				if v := pairOrders[sid]; len(v) > 0 && v[0].Symbol == s {
					testOrders = append(testOrders, v...)
				}
			}
		}
		rangeEnd += w.intervalMS
		if rangeEnd-rangeStart > w.maxBackMS {
			rangeStart = rangeEnd - w.maxBackMS
		}
	}
	return testOrders, nil
}
