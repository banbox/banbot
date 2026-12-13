package opt

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/cliui"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/exg"
	"github.com/banbox/banbot/fsx"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/download"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"

	utils2 "github.com/banbox/banexg/utils"
	"github.com/spf13/cobra"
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

var (
	factorRegistry   = make(map[string]FactorFunc)
	factorRegistryMu sync.RWMutex
)

// RegisterFactor registers a process-wide factor definition.
func RegisterFactor(name string, factor FactorFunc) {
	if name == "" {
		panic("factor name must not be empty")
	}
	if factor == nil {
		panic("factor function must not be nil")
	}
	factorRegistryMu.Lock()
	factorRegistry[name] = factor
	factorRegistryMu.Unlock()
}

// GetFactor returns a registered factor definition.
func GetFactor(name string) (FactorFunc, bool) {
	factorRegistryMu.RLock()
	factor, ok := factorRegistry[name]
	factorRegistryMu.RUnlock()
	return factor, ok
}

// UnregisterFactor removes a process-wide factor definition.
func UnregisterFactor(name string) {
	factorRegistryMu.Lock()
	delete(factorRegistry, name)
	factorRegistryMu.Unlock()
}

// SnapshotFactors returns a detached view of the factor registry.
func SnapshotFactors() map[string]FactorFunc {
	factorRegistryMu.RLock()
	defer factorRegistryMu.RUnlock()
	result := make(map[string]FactorFunc, len(factorRegistry))
	for name, factor := range factorRegistry {
		result[name] = factor
	}
	return result
}

// BtFactors evaluates rolling factors with state owned by one
// runtime. It does not initialize, reset, or restore process-wide state.
func BtFactors(args []string, deps *biz.RuntimeDeps) error {
	command, options := newBtFactorsCommand()
	command.SetArgs(args)
	if err := command.ParseFlags(args); err != nil {
		return err
	}
	reportDeps := NewReportDeps(deps)
	if err := reportDeps.validateResult(); err != nil {
		return err
	}
	if options.output != "" {
		options.output = reportDeps.Config.ParsePath(options.output)
		if err := fsx.EnsureDir(options.output, 0755); err != nil {
			return err
		}
	}
	return btFactorsWithReportDeps(options, reportDeps)
}

type btFactorsOptions struct {
	configs  config.ArrString
	factor   string
	input    string
	output   string
	minBack  string
	maxBack  string
	interval string
	download bool
}

// NewBtFactorsCommandWithRun builds the command for an explicit composition
// root that owns runtime construction. run receives the parsed --config paths
// and the normalized flag list for BtFactors.
func NewBtFactorsCommandWithRun(run func(configs, args []string) error) *cobra.Command {
	command, options := newBtFactorsCommand()
	command.RunE = func(_ *cobra.Command, _ []string) error {
		if run == nil {
			return errs.NewMsg(errs.CodeParamRequired, "factor runtime callback is required")
		}
		return run(slices.Clone(options.configs), options.args())
	}
	return command
}

func newBtFactorsCommand() (*cobra.Command, *btFactorsOptions) {
	options := &btFactorsOptions{}
	command := &cobra.Command{
		Use:         "bt-factor",
		Aliases:     []string{"bt_factor"},
		Short:       "backtest factors with orders",
		Args:        cobra.NoArgs,
		Annotations: map[string]string{},
	}
	command.Flags().StringArrayVar((*[]string)(&options.configs), "config", nil, "config path; may be repeated")
	command.Flags().StringVar(&options.factor, "factor", "", "factor to test")
	command.Flags().StringVar(&options.input, "in", "", "orders file containing all pairs")
	command.Flags().StringVar(&options.output, "out", "", "output directory")
	command.Flags().StringVar(&options.minBack, "min-back", "1y", "minimum lookback period")
	command.Flags().StringVar(&options.maxBack, "max-back", "2y", "maximum lookback period")
	command.Flags().StringVar(&options.interval, "interval", "4M", "interval between refreshes")
	command.Flags().BoolVar(&options.download, "down", false, "download missing klines")
	return command, options
}

func (o *btFactorsOptions) args() []string {
	args := make([]string, 0, len(o.configs)+12)
	for _, path := range o.configs {
		args = append(args, "--config", path)
	}
	args = append(args, "--factor", o.factor, "--in", o.input, "--out", o.output,
		"--min-back", o.minBack, "--max-back", o.maxBack, "--interval", o.interval)
	if o.download {
		args = append(args, "--down")
	}
	return args
}

func btFactorsWithReportDeps(options *btFactorsOptions, deps *ReportDeps) error {
	if deps == nil {
		return errs.NewMsg(core.ErrBadConfig, "factor report dependencies are required")
	}
	var err *errs.Error // all assignments below receive *errs.Error; keep concrete type to avoid typed-nil
	cfg := deps.configView()
	if cfg == nil || deps.Config == nil {
		return errs.NewMsg(core.ErrBadConfig, "factor runtime config is required")
	}
	parsePath := deps.Config.ParsePath
	dateStr := deps.dateStr
	if cfg.TimeRange == nil {
		return errs.NewMsg(core.ErrBadConfig, "factor time range is required")
	}
	startMs := cfg.TimeRange.StartMS
	endMS := cfg.TimeRange.EndMS
	if cfg.BaseCurrency == "" {
		return errors.New("`base_currency` in yml is required")
	}
	var tfSecs int
	var orders []*ormo.InOutOrder
	if options.input == "" {
		return errors.New("--in is required")
	} else {
		options.input = parsePath(options.input)
	}
	facFunc, ok := GetFactor(options.factor)
	if !ok || facFunc == nil {
		return errors.New("--factor is invalid")
	}
	orders, err = ormo.LoadOrdersGob(options.input)
	if err != nil {
		return err
	}
	var exsMap = make(map[int32]*orm.Instrument)
	var pairMap = make(map[string]int32)
	var totalCost float64
	var validOdNum int
	if len(orders) > 0 {
		startMs = orders[0].RealEnterMS()
		endMS = orders[0].RealExitMS()
		for _, od := range orders {
			curStart := od.RealEnterMS()
			if curStart < startMs && curStart > 0 {
				startMs = curStart
			}
			curEnd := od.RealExitMS()
			if curEnd > endMS {
				endMS = curEnd
			}
			tfSecs = max(tfSecs, utils2.TFToSecs(od.Timeframe))
			curCost := od.EnterCost()
			if curCost > 0 {
				totalCost += curCost
				validOdNum += 1
			}
			if _, ok = pairMap[od.Symbol]; !ok {
				var exs *orm.Instrument
				exs, err = deps.symbol(od.Symbol)
				if err != nil {
					return err
				}
				exsMap[exs.ID] = exs
				pairMap[od.Symbol] = exs.ID
			}
		}
	} else {
		return errors.New("orders is empty")
	}
	if validOdNum == 0 {
		return errors.New("no valid orders")
	}
	if tfSecs == 0 {
		tfSecs = utils2.TFToSecs("1d")
	}
	minBackMSecs := int64(utils2.TFToSecs(options.minBack) * 1000)
	maxBackMSecs := int64(utils2.TFToSecs(options.maxBack) * 1000)
	intvMSecs := int64(utils2.TFToSecs(options.interval) * 1000)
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
	if options.download {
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
		venues := make(map[string]banexg.BanExchange)
		venueItems := make(map[string]map[int32]*orm.Instrument)
		for sid, exs := range exsMap {
			exchange := deps.dataExchange(exs)
			if exchange == nil {
				return errs.NewMsg(errs.CodeNotSupport, "%s belongs to no market of this runtime: no data venue", exs.Key())
			}
			id := exg.VenueID(exchange)
			if venueItems[id] == nil {
				venues[id], venueItems[id] = exchange, make(map[int32]*orm.Instrument)
			}
			venueItems[id][sid] = exs
		}
		for _, id := range slices.Sorted(maps.Keys(venues)) {
			err = download.BulkDownOHLCVWithOptions(venues[id], venueItems[id], tf, startMs, endMS, 0, progress, options)
			if err != nil {
				return err
			}
		}
	}
	// 滚动测试因子
	avgCost := totalCost / float64(validOdNum)
	rangeStart := startMs
	rangeEnd := startMs + minBackMSecs
	var testOrders []*ormo.InOutOrder
	for rangeEnd+intvMSecs/5 < endMS {
		pairOrders, err := cutOrdersInRange(orders, rangeStart, rangeEnd, deps)
		if err != nil {
			return err
		}
		pairInfos, err := calcPairStats(pairOrders, rangeStart, rangeEnd, tf, deps)
		if err != nil {
			return err
		}
		pairs, err_ := facFunc(FacArgs{
			Pairs:        pairInfos,
			AvgOrderCost: avgCost,
			TimeFrame:    tf,
			TFMSecs:      tfMSecs,
			StartMS:      rangeStart,
			EndMS:        rangeEnd,
			MinBack:      options.minBack,
			MinBackMS:    minBackMSecs,
			MaxBack:      options.maxBack,
			MaxBackMS:    maxBackMSecs,
			Interval:     options.interval,
			IntervalMS:   intvMSecs,
		})
		if err_ != nil {
			return err_
		}
		startDate := dateStr(rangeStart, core.DefaultDateFmt)
		endDate := dateStr(rangeEnd, core.DefaultDateFmt)
		rangeStr := fmt.Sprintf("%s-%s", startDate, endDate)
		deps.logger().Info("select pairs", zap.String("range", rangeStr), zap.Strings("arr", pairs))
		// 使用选中品种，交易interval时间段
		pairOrders, err = cutOrdersInRange(orders, rangeEnd, rangeEnd+intvMSecs, deps)
		if err != nil {
			return err
		}
		// the factor selects pair names: a name selects its instrument in every market that lists it
		for _, s := range pairs {
			for _, sid := range sortedPairSids(pairOrders) {
				if v := pairOrders[sid]; len(v) > 0 && v[0].Symbol == s {
					testOrders = append(testOrders, v...)
				}
			}
		}
		rangeEnd += intvMSecs
		if rangeEnd-rangeStart > maxBackMSecs {
			rangeStart = rangeEnd - maxBackMSecs
		}
	}
	_, err = calcBtResultWithDeps(testOrders, cfg.WalletAmounts, options.output, deps)
	if err != nil {
		return err
	}
	return nil
}
