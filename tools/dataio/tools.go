package dataio

import (
	"archive/zip"
	"cmp"
	"context"
	"encoding/csv"
	"encoding/gob"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/banbox/banbot/orm/adjust"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/cliui"
	"github.com/banbox/banbot/colls"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/data"
	datareplay "github.com/banbox/banbot/data/replay"
	exgmarket "github.com/banbox/banbot/exg/market"
	exgvenue "github.com/banbox/banbot/exg/venue"
	"github.com/banbox/banbot/fsx"
	"github.com/banbox/banbot/goods"
	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/download"
	ormSeries "github.com/banbox/banbot/orm/series"
	ormStorage "github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/stats/corr"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"github.com/sasha-s/go-deadlock"

	utils2 "github.com/banbox/banexg/utils"
	"go.uber.org/zap"
)

// KlineLoadRuntimeDeps owns the concrete dependencies used while importing a
// zip member. The query handle, symbols, and markets all come from one
// Runtime so the import never reaches package-level ORM or exchange facades.
// The archive names its members by the market ids of ONE venue, so the import
// works on one market: Market, else the runtime's only market.
type KlineLoadRuntimeDeps struct {
	Context context.Context
	Queries *ormStorage.Queries
	Symbols *ormCatalog.Catalog
	Markets *exgmarket.Markets
	// Market is the market the archive belongs to; nil = the runtime's only market (typed error with several).
	Market *exgmarket.MarketCtx
}

func LoadZipSeries(deps *KlineLoadRuntimeDeps) fsx.FuncReadZipItem {
	return func(inPath string, fid int, file *zip.File, _ interface{}) *errs.Error {
		return LoadZipFile(inPath, fid, file, deps)
	}
}

func LoadZipFile(inPath string, _ int, file *zip.File, deps *KlineLoadRuntimeDeps) *errs.Error {
	if deps == nil || deps.Queries == nil || deps.Symbols == nil || deps.Markets.Len() == 0 {
		return errs.NewMsg(core.ErrBadConfig, "kline import runtime dependencies are required")
	}
	market := deps.Market
	if market == nil {
		var marketErr *errs.Error
		market, marketErr = deps.Markets.Pick("kline zip import", "", "--market <label>")
		if marketErr != nil {
			return marketErr
		}
	}
	cleanName := strings.Split(filepath.Base(file.Name), ".")[0]
	exgName := market.DataVenueID()
	exchange := market.DataExchange()
	yearStr := strings.Split(filepath.Base(inPath), ".")[0]
	year, _ := strconv.Atoi(yearStr)
	mar, err := exchange.MapMarket(cleanName, year)
	if err != nil {
		log.Warn("symbol invalid", zap.String("id", cleanName), zap.String("error", err.Short()))
		return nil
	}
	exs, err_ := orm.NewInstrument(exgName, exchange.Info(), mar)
	if err_ != nil {
		return errs.New(core.ErrInvalidSymbol, err_)
	}
	err = deps.Symbols.EnsureInstruments(deps.Context, []*orm.Instrument{exs})
	if err != nil {
		return err
	}
	sess := deps.Queries
	fReader, err_ := file.Open()
	if err_ != nil {
		return errs.New(errs.CodeIOReadFail, err_)
	}
	rows, err_ := csv.NewReader(fReader).ReadAll()
	if err_ != nil {
		return errs.New(errs.CodeIOReadFail, err_)
	}
	if len(rows) <= 1 {
		return nil
	}
	klines, tfMSecs := parseKlineCSVRows(rows)
	sort.Slice(klines, func(i, j int) bool {
		return klines[i].Time < klines[j].Time
	})
	if len(klines) == 0 {
		log.Warn("no valid kline rows in csv, skip", zap.String("id", exs.Symbol), zap.String("path", inPath))
		return nil
	}
	startMS, endMS := klines[0].Time, klines[len(klines)-1].Time
	timeFrame := utils2.SecsToTF(int(tfMSecs / 1000))
	timeFrame, err = ormSeries.GetDownTF(timeFrame)
	if err != nil {
		log.Warn("get down tf fail", zap.Int64("ms", tfMSecs), zap.String("id", exs.Symbol),
			zap.String("path", inPath), zap.String("error", err.Short()))
		return nil
	}
	tfMSecs = int64(utils2.TFToSecs(timeFrame) * 1000)
	// Filter non-trading time periods and trading volumes of 0
	// 过滤非交易时间段，成交量为0的
	// The non-trading stretches come from the instrument's calendar (none for one that trades around the
	// clock). Load it for the imported range first; without a calendar nothing is filtered.
	if calErr := deps.Symbols.Calendars().Ensure(deps.Context, orm.CalendarNeed{
		Instruments: []*orm.Instrument{exs}, StartMS: startMS, EndMS: endMS + tfMSecs,
	}); calErr != nil {
		log.Warn("trading calendar does not cover the imported klines, non-trading time is not filtered",
			zap.String("id", exs.Symbol), zap.String("error", calErr.Short()))
	}
	holes := orm.ClosedRanges(exs, startMS, endMS)
	if len(holes) > 0 {
		newKlines := filterKlinesByClosedRanges(klines, holes, tfMSecs, exs)
		if len(newKlines) == 0 {
			return nil
		}
		klines = newKlines
	}
	oldStart, oldEnd := ormSeries.On(sess).GetKlineRange(deps.Context, exs.ID, timeFrame)
	if oldStart <= startMS && endMS <= oldEnd {
		// 都已存在，无需写入
		return nil
	}
	if oldStart > 0 {
		newKlines := dropKlinesInRange(klines, oldStart, oldEnd)
		if len(newKlines) == 0 {
			return nil
		}
		klines = newKlines
	}
	startMS, endMS = klines[0].Time, klines[len(klines)-1].Time
	log.Info("insert", zap.String("symbol", exs.Symbol), zap.Int32("sid", exs.ID),
		zap.Int("num", len(klines)), zap.Time("start", time.UnixMilli(startMS)), zap.Time("end", time.UnixMilli(endMS)))
	// K-line aggregation must preserve the zero-volume and sparse-bucket rules.
	seriesRows := ormSeries.KLinesToSeries(exs, timeFrame, klines, nil, false, true)
	num, err := ormSeries.On(sess).Insert(deps.Context, ormSeries.InsertRequest{TimeFrame: timeFrame, Ins: exs, Rows: seriesRows, AggBig: false})
	if err == nil && num > 0 {
		// insert data for big timeframes 插入更大周期
		return aggBigSeriesWithSymbolState(deps.Context, deps.Symbols, sess, seriesRows, tfMSecs, exs, exchange)
	}
	return err
}

// parseKlineCSVRows converts csv rows into klines (rows with a zero time are skipped) and returns the smallest
// positive gap between consecutive rows in milliseconds as the raw timeframe estimate.
func parseKlineCSVRows(rows [][]string) ([]*banexg.Kline, int64) {
	klines := make([]*banexg.Kline, 0, len(rows))
	lastMS := int64(0)
	tfMSecs := int64(math.MaxInt64)
	for _, r := range rows {
		barTime, _ := strconv.ParseInt(r[0], 10, 64)
		o, _ := strconv.ParseFloat(r[1], 64)
		h, _ := strconv.ParseFloat(r[2], 64)
		l, _ := strconv.ParseFloat(r[3], 64)
		c, _ := strconv.ParseFloat(r[4], 64)
		v, _ := strconv.ParseFloat(r[5], 64)
		var d float64
		if len(r) > 6 {
			d, _ = strconv.ParseFloat(r[6], 64)
		}
		if barTime == 0 {
			continue
		}
		timeDiff := barTime - lastMS
		lastMS = barTime
		if timeDiff > 0 && timeDiff < tfMSecs {
			tfMSecs = timeDiff
		}
		klines = append(klines, &banexg.Kline{
			Time:      barTime,
			Open:      o,
			High:      h,
			Low:       l,
			Close:     c,
			Volume:    v,
			BuyVolume: d,
		})
	}
	return klines, tfMSecs
}

// filterKlinesByClosedRanges drops klines inside the closed (non-trading) ranges. Klines with volume inside a
// closed range are merged into the nearest valid bar (within 10 bars).
func filterKlinesByClosedRanges(klines []*banexg.Kline, holes [][2]int64, tfMSecs int64, exs *orm.Instrument) []*banexg.Kline {
	holeNum := len(holes)
	newKlines := make([]*banexg.Kline, 0, len(klines))
	hi := 0
	var half *banexg.Kline
	unExpNum := 0
	dayMSecs := int64(utils2.TFToSecs("1d") * 1000)
	for i, k := range klines {
		for hi < holeNum && holes[hi][1] <= k.Time {
			if unExpNum > 0 {
				half = settleClosedRange(holes[hi], unExpNum, tfMSecs, dayMSecs, exs, half)
				unExpNum = 0
			}
			hi += 1
		}
		if hi >= holeNum {
			newKlines = append(newKlines, klines[i:]...)
			break
		}
		if half != nil {
			// There are extra ones in front, merge them together.
			// 有前面额外的，合并到一起
			if k.High < half.High {
				k.High = half.High
			}
			if k.Low > half.Low {
				k.Low = half.Low
			}
			k.Open = half.Open
			k.Volume += half.Volume
			half = nil
		}
		h := holes[hi]
		if k.Time < h[0] {
			// 有效时间内
			newKlines = append(newKlines, k)
		} else if k.Volume > 0 {
			// During non-trading hours, but there is trading volume, it will be merged into the most recent valid bar.
			// 非交易时间段内，但有成交量，合并到最近有效bar
			unExpNum += 1
			if h[1]-k.Time < k.Time-h[0] {
				//离后面更近，合并到下一个
				if h[1]-k.Time < tfMSecs*10 {
					half = k
				}
			} else if len(newKlines) > 0 {
				// 离前面更近，合并到上一个（最多10个）
				mergeKlineIntoPrev(newKlines[len(newKlines)-1], k, tfMSecs)
			}
		}
	}
	return newKlines
}

// settleClosedRange reports (or discards the pending half bar) once a closed range that received
// unExpNum off-hours bars has been passed, and returns the updated pending half bar.
func settleClosedRange(h [2]int64, unExpNum int, tfMSecs, dayMSecs int64, exs *orm.Instrument, half *banexg.Kline) *banexg.Kline {
	if h[1]-h[0] >= dayMSecs {
		// Non-trading period exceeds 1 day
		// 非交易时间段超过1天
		expNum := int((h[1] - h[0]) / tfMSecs)
		if unExpNum*20 > expNum {
			// During non-trading hours, if the number of valid bars is at least 5%, a warning will be output
			// 非交易时间内，有效bar数量至少5%，则输出警告
			log.Warn("find klines in non-trade time", zap.Int32("sid", exs.ID),
				zap.Int("num", unExpNum), zap.Time("start", time.UnixMilli(h[0])),
				zap.Time("end", time.UnixMilli(h[1])))
		} else if unExpNum > 20 {
			half = nil
		}
	}
	return half
}

// mergeKlineIntoPrev folds an off-hours kline into the previous valid bar when it is within 10 bars of it.
func mergeKlineIntoPrev(p, k *banexg.Kline, tfMSecs int64) {
	if k.Time-p.Time >= tfMSecs*10 {
		return
	}
	if p.High < k.High {
		p.High = k.High
	}
	if p.Low > k.Low {
		p.Low = k.Low
	}
	p.Close = k.Close
	p.Volume += k.Volume
	p.BuyVolume = k.BuyVolume
}

// dropKlinesInRange keeps only klines outside [oldStart, oldEnd).
func dropKlinesInRange(klines []*banexg.Kline, oldStart, oldEnd int64) []*banexg.Kline {
	newKlines := make([]*banexg.Kline, 0, len(klines))
	for _, k := range klines {
		if k.Time < oldStart || k.Time >= oldEnd {
			newKlines = append(newKlines, k)
		}
	}
	return newKlines
}

func aggBigSeriesWithSymbolState(ctx context.Context, symbols *ormCatalog.Catalog, sess *ormStorage.Queries, rows []*orm.DataSeries, tfMSecs int64, exs *orm.Instrument,
	exchange banexg.Venue,
) *errs.Error {
	if len(rows) == 0 {
		return nil
	}
	aggList := ormSeries.GetKlineAggs()
	var err *errs.Error
	var num int64
	for _, agg := range aggList[1:] {
		if agg.MSecs <= tfMSecs {
			continue
		}
		aggRows, _, err_ := orm.ResampleDataSeriesWithSymbolState(symbols, exs, agg.TimeFrame, rows, nil, agg.MSecs, 0, tfMSecs, symbols.Calendar(exs), false)
		if err_ != nil {
			return errs.New(core.ErrInvalidBars, err_)
		}
		if len(aggRows) == 0 {
			continue
		}
		num, err = ormSeries.On(sess).Insert(ctx, ormSeries.InsertRequest{TimeFrame: agg.TimeFrame, Ins: exs, Rows: aggRows, AggBig: false})
		if err != nil {
			return err
		}
		if num == 0 {
			break
		}
	}
	return nil
}

// KlineAggRuntimeDeps defines the runtime-owned aggregate inputs. Confirm is
// kept injectable so the command retains its destructive-operation prompt.
type KlineAggRuntimeDeps struct {
	Context context.Context
	Queries *ormStorage.Queries
	Symbols *ormCatalog.Catalog
	Markets *exgmarket.Markets
	// Market is the market to aggregate: only its instruments are touched. nil = the runtime's only market
	// (typed error with several).
	Market  *exgmarket.MarketCtx
	StartMS int64
	EndMS   int64
	Confirm func([]string, string, string, bool) bool
}

// scopeMarkets is the market a data tool works on: the selected one, else the runtime's only market. With several
// markets and none selected it is the typed CodeNotSupport error naming the labels and `--market`: a tool never
// guesses which market's instruments (and bar family) it reads, rewrites or deletes.
func ScopeMarkets(markets *exgmarket.Markets, selected *exgmarket.MarketCtx, operation string) ([]*exgmarket.MarketCtx, *errs.Error) {
	if selected != nil {
		if markets.Len() > 0 && markets.Get(selected.Label) != selected {
			return nil, errs.NewMsg(errs.CodeParamInvalid, "%s: market %q is not a market of this runtime (%s)", operation, selected.Label, strings.Join(markets.Labels(), ", "))
		}
		return []*exgmarket.MarketCtx{selected}, nil
	}
	market, err := markets.Pick(operation, "", "--market <label>")
	if err != nil {
		return nil, err
	}
	return []*exgmarket.MarketCtx{market}, nil
}

// marketInstruments lists the instruments of the markets, by symbol. Symbols are unique within one market; a
// duplicate across several markets keeps the first market in label order, as Catalog.Resolve does.
func marketInstruments(symbols *ormCatalog.Catalog, markets []*exgmarket.MarketCtx) map[string]*orm.Instrument {
	res := make(map[string]*orm.Instrument)
	for _, market := range markets {
		for symbol, exs := range symbols.MarketSymbols(market) {
			if _, ok := res[symbol]; !ok {
				res[symbol] = exs
			}
		}
	}
	return res
}

// marketNames describes the markets for a prompt: "label (data venue)".
func marketNames(markets []*exgmarket.MarketCtx) string {
	names := make([]string, 0, len(markets))
	for _, market := range markets {
		names = append(names, fmt.Sprintf("%s (%s)", market.Label, market.DataVenueID()))
	}
	return strings.Join(names, ", ")
}

// resolveInMarkets looks a canonical symbol up in the markets, in label order.
func resolveInMarkets(symbols *ormCatalog.Catalog, markets []*exgmarket.MarketCtx, symbol string) (*orm.Instrument, *exgmarket.MarketCtx, *errs.Error) {
	labels := make([]string, 0, len(markets))
	for _, market := range markets {
		if exs, err := symbols.ResolveIn(market, symbol); err == nil {
			return exs, market, nil
		}
		labels = append(labels, market.Label)
	}
	return nil, nil, errs.NewMsg(core.ErrInvalidSymbol, "%s is not an instrument of market %s", symbol, strings.Join(labels, ", "))
}

// AggOptions select what AggBigKlines aggregates: the timeframes above TimeFrames[0] (default 1m) of Pairs
// (empty = every instrument of the market, after a confirmation).
type AggOptions struct {
	Pairs      []string
	TimeFrames []string
}

func AggBigKlines(opts AggOptions, deps *KlineAggRuntimeDeps) *errs.Error {
	if deps == nil || deps.Queries == nil || deps.Symbols == nil || deps.Markets.Len() == 0 {
		return errs.NewMsg(core.ErrBadConfig, "kline aggregate runtime dependencies are required")
	}
	minTF := "1m"
	if len(opts.TimeFrames) > 0 {
		minTF = opts.TimeFrames[0]
	}
	log.Info("try agg timeFrames above " + minTF)
	pairs := opts.Pairs
	scope, scopeErr := ScopeMarkets(deps.Markets, deps.Market, "kline aggregation")
	if scopeErr != nil {
		return scopeErr
	}
	exsMap := marketInstruments(deps.Symbols, scope)
	if len(pairs) == 0 {
		confirm := deps.Confirm
		if confirm == nil {
			confirm = cliui.ReadConfirm
		}
		if !confirm([]string{
			fmt.Sprintf("agg for %v symbols of market %s, input `y` to continue", len(exsMap), marketNames(scope)),
		}, "y", "n", true) {
			return nil
		}
	} else {
		keeps := make(map[string]*orm.Instrument)
		for _, pair := range pairs {
			exs, ok := exsMap[pair]
			if !ok {
				return errs.NewMsg(errs.CodeParamInvalid, "%v is invalid", pair)
			}
			keeps[pair] = exs
		}
		exsMap = keeps
	}
	sess := deps.Queries
	minMSecs := int64(utils2.TFToSecs(minTF) * 1000)
	yearMSecs := int64(utils2.TFToSecs("1y") * 1000)
	startMS, endMS := deps.StartMS, deps.EndMS
	firstEndMS := utils2.AlignTfMSecs(startMS+yearMSecs, yearMSecs)
	pBar := cliui.NewPrgBar(len(exsMap), "aggTf")
	defer pBar.Close()
	for _, exs := range exsMap {
		pBar.Add(1)
		curStartMS, curEndMS := startMS, firstEndMS
		for curStartMS < endMS {
			rows, err := ormSeries.On(sess).Read(deps.Context, ormSeries.ReadRequest{Ins: exs, TimeFrame: minTF, StartMS: curStartMS, EndMS: curEndMS, Limit: 0, WithUnfinished: false})
			if err != nil {
				return err
			}
			if len(rows) > 0 {
				// the alignment offsets are those of the instrument's own data venue
				exchange := biz.InstrumentMarket(deps.Symbols, deps.Markets, exs).DataExchange()
				err = aggBigSeriesWithSymbolState(deps.Context, deps.Symbols, sess, rows, minMSecs, exs, exchange)
				if err != nil {
					return err
				}
			}
			curStartMS = curEndMS
			curEndMS += yearMSecs
		}
	}
	return nil
}

var adjMap = map[string]int{
	"pre":  core.AdjFront,
	"post": core.AdjBehind,
	"none": core.AdjNone,
	"":     0,
}

type KlineMaintenanceDeps struct {
	Context context.Context
	Queries *ormStorage.Queries
	Symbols *ormCatalog.Catalog
	Config  *config.Config
	Markets *exgmarket.Markets
	// Market is the market the tool works on: only its instruments are exported, purged or listed. nil = the
	// runtime's only market (typed error with several).
	Market   *exgmarket.MarketCtx
	Logger   *zap.Logger
	Location *time.Location
	Confirm  func([]string, string, string, bool) bool
}

// ExportOptions select the klines ExportKlines writes to CSV files in Out: Pairs (empty = every instrument of
// the market) by TimeFrames, with Adj one of pre/post/none.
type ExportOptions struct {
	Out        string
	Pairs      []string
	TimeFrames []string
	Adj        string
}

func ExportKlines(opts ExportOptions, deps *KlineMaintenanceDeps, prg cliui.PrgCB) *errs.Error {
	if deps == nil || deps.Queries == nil || deps.Symbols == nil || deps.Config == nil || deps.Markets.Len() == 0 || deps.Logger == nil || deps.Location == nil {
		return errs.NewMsg(core.ErrBadConfig, "kline export runtime dependencies are required")
	}
	if opts.Out == "" {
		return errs.NewMsg(errs.CodeParamRequired, "--out is required")
	}
	scope, scopeErr := ScopeMarkets(deps.Markets, deps.Market, "kline export")
	if scopeErr != nil {
		return scopeErr
	}
	pairs := slices.Clone(opts.Pairs)
	if len(pairs) == 0 {
		// No target is provided, export every instrument of the selected market
		// 未提供标的，导出所选市场的全部品种
		for symbol := range marketInstruments(deps.Symbols, scope) {
			pairs = append(pairs, symbol)
		}
		if len(pairs) == 0 {
			return errs.NewMsg(errs.CodeParamRequired, "--pairs is required")
		}
		sort.Strings(pairs)
	}
	if len(opts.TimeFrames) == 0 {
		return errs.NewMsg(errs.CodeParamRequired, "--timeframes is required")
	}
	adjVal, adjValid := adjMap[opts.Adj]
	if !adjValid {
		return errs.NewMsg(errs.CodeParamRequired, "--adj should be pre/post/none")
	}
	sess := deps.Queries
	err_ := fsx.EnsureDir(opts.Out, 0755)
	if err_ != nil {
		return errs.New(errs.CodeIOWriteFail, err_)
	}
	var start, stop int64
	if deps.Config.TimeRange != nil {
		start, stop = deps.Config.TimeRange.StartMS, deps.Config.TimeRange.EndMS
	}
	startStr := time.UnixMilli(start).In(deps.Location).Format(core.DefaultDateFmt)
	endStr := time.UnixMilli(stop).In(deps.Location).Format(core.DefaultDateFmt)
	deps.Logger.Info("export kline", zap.Strings("tf", opts.TimeFrames), zap.String("dt", startStr+" - "+endStr),
		zap.String("adj", opts.Adj), zap.Int("num", len(pairs)))
	names, err := fsx.FindPathNames(opts.Out, ".zip")
	if err != nil {
		return err
	}
	handles := make(map[string]bool)
	for _, n := range names {
		parts := strings.Split(strings.ReplaceAll(n, ".zip", ""), "_")
		handles[strings.Join(parts[:len(parts)-1], "_")] = true
	}
	tfNum := len(opts.TimeFrames)
	pBar := cliui.NewPrgBar(len(pairs)*tfNum, "Export")
	if prg != nil {
		pBar.PrgCbs = append(pBar.PrgCbs, prg)
	}
	defer pBar.Close()
	for _, symbol := range pairs {
		clean := strings.ReplaceAll(strings.ReplaceAll(symbol, "/", "_"), ":", "_")
		if _, ok := handles[clean]; ok {
			pBar.Add(tfNum)
			deps.Logger.Info("skip exist", zap.String("symbol", symbol))
			continue
		}
		deps.Logger.Info("handle", zap.String("symbol", symbol))
		exs, _, err := resolveInMarkets(deps.Symbols, scope, symbol)
		if err != nil {
			pBar.Add(tfNum)
			deps.Logger.Warn("export fail", zap.String("symbol", symbol), zap.Error(err))
			continue
		}
		for _, tf := range opts.TimeFrames {
			adjs, klines, err := download.On(sess).GetOHLCV(exs, tf, start, stop, 0, false)
			if err != nil {
				return err
			}
			klines = download.ApplyAdj(adjs, klines, adjVal, 0, 0)
			csvRows := fsx.KlineToStr(klines, deps.Location)
			path := filepath.Join(opts.Out, fmt.Sprintf("%s_%s.csv", clean, tf))
			err = fsx.WriteCsvFile(path, csvRows, true)
			if err != nil {
				return err
			}
			pBar.Add(1)
		}
	}
	deps.Logger.Info("export kline complete")
	return nil
}

// PurgeOptions select what PurgeKlines deletes: Pairs (empty = every instrument of the market, or those of
// ExgReal when set) by TimeFrames (empty = every timeframe).
type PurgeOptions struct {
	Pairs      []string
	TimeFrames []string
	ExgReal    string
}

func PurgeKlines(opts PurgeOptions, deps *KlineMaintenanceDeps) *errs.Error {
	if deps == nil || deps.Queries == nil || deps.Symbols == nil || deps.Config == nil || deps.Markets.Len() == 0 || deps.Logger == nil {
		return errs.NewMsg(core.ErrBadConfig, "kline purge runtime dependencies are required")
	}
	sess := deps.Queries
	scope, scopeErr := ScopeMarkets(deps.Markets, deps.Market, "kline purge")
	if scopeErr != nil {
		return scopeErr
	}
	// 搜索需要删除的标的
	// Search for the target to be deleted
	exsList := make([]*orm.Instrument, 0)
	if len(opts.Pairs) > 0 {
		for _, symbol := range opts.Pairs {
			exs, _, err := resolveInMarkets(deps.Symbols, scope, symbol)
			if err != nil {
				return err
			}
			exsList = append(exsList, exs)
		}
	} else {
		for _, exs := range marketInstruments(deps.Symbols, scope) {
			exsList = append(exsList, exs)
		}
	}
	if opts.ExgReal != "" {
		filtered := make([]*orm.Instrument, 0, len(exsList))
		for _, exs := range exsList {
			if exs.Scope == opts.ExgReal {
				filtered = append(filtered, exs)
			}
		}
		exsList = filtered
	}
	if len(exsList) == 0 {
		return errs.NewMsg(errs.CodeRunTime, "no matching pairs found for the given arguments")
	}
	// 输出信息要求确认
	// Output information requires confirmation
	pairs := make([]string, 0, len(exsList))
	for _, exs := range exsList {
		pairs = append(pairs, exs.Symbol)
	}
	tfList := opts.TimeFrames
	if len(tfList) == 0 {
		aggs := ormSeries.GetKlineAggs()
		for _, a := range aggs {
			tfList = append(tfList, a.TimeFrame)
		}
	}
	confirm := deps.Confirm
	if confirm == nil {
		confirm = cliui.ReadConfirm
	}
	isOk := confirm([]string{
		fmt.Sprintf("markets: %s, exg_real: %s", marketNames(scope), opts.ExgReal),
		fmt.Sprintf("date range: all"),
		fmt.Sprintf("timeFrames: %s", strings.Join(tfList, ", ")),
		fmt.Sprintf("symbols(%v): %s", len(exsList), strings.Join(pairs, ", ")),
		"input `y` to delete, `n` to cancel:",
	}, "y", "n", true)
	if !isOk {
		return nil
	}
	// 删除符合要求的数据
	// Delete the data that meets the requirements
	err := download.On(sess).DelKData(deps.Context, exsList, tfList, 0, 0)
	if err != nil {
		return err
	}
	deps.Logger.Info("all purge complete")
	return nil
}

// AdjExportOptions select the adjustment factors ExportAdjFactors writes to Out for Pairs.
type AdjExportOptions struct {
	Out   string
	Pairs []string
}

func ExportAdjFactors(opts AdjExportOptions, deps *KlineMaintenanceDeps) *errs.Error {
	if deps == nil || deps.Context == nil || deps.Queries == nil || deps.Symbols == nil || deps.Markets.Len() == 0 || deps.Logger == nil || deps.Location == nil {
		return errs.NewMsg(core.ErrBadConfig, "adjustment export runtime dependencies are required")
	}
	if opts.Out == "" {
		return errs.NewMsg(errs.CodeParamRequired, "--out is required")
	}
	if len(opts.Pairs) == 0 {
		return errs.NewMsg(errs.CodeParamRequired, "--pairs is required")
	}
	err_ := fsx.EnsureDir(opts.Out, 0755)
	if err_ != nil {
		return errs.New(errs.CodeIOWriteFail, err_)
	}
	sess := deps.Queries
	scope, scopeErr := ScopeMarkets(deps.Markets, deps.Market, "adjustment-factor export")
	if scopeErr != nil {
		return scopeErr
	}
	for _, symbol := range opts.Pairs {
		deps.Logger.Info("handle", zap.String("symbol", symbol))
		exs, _, err := resolveInMarkets(deps.Symbols, scope, symbol)
		if err != nil {
			return err
		}
		facs, err_ := adjust.On(sess).GetAdjFactors(deps.Context, exs.ID)
		if err_ != nil {
			return ormStorage.NewDbErr(core.ErrDbReadFail, err_)
		}
		sort.Slice(facs, func(i, j int) bool {
			return facs[i].StartMs < facs[j].StartMs
		})
		rows := make([][]string, 0, len(facs))
		for _, f := range facs {
			dateStr := time.UnixMilli(f.StartMs).In(deps.Location).Format(core.DefaultDateFmt)
			subCode := ""
			if f.SubID > 0 {
				it := deps.Symbols.BySID(f.SubID)
				if it != nil {
					subCode = it.Symbol
				}
			}
			row := []string{
				subCode,
				dateStr,
				strconv.FormatFloat(f.Factor, 'f', -1, 64),
			}
			rows = append(rows, row)
		}
		cleanSymbol := strings.ReplaceAll(strings.ReplaceAll(symbol, "/", "_"), ":", "_")
		path := filepath.Join(opts.Out, cleanSymbol+"_adj.csv")
		err = fsx.WriteCsvFile(path, rows, false)
		if err != nil {
			return err
		}
	}
	return nil
}

/*
CalcCorrelation calculate correlation for pairs; generate csv or images
*/
type CorrelationRuntimeDeps struct {
	Queries *ormStorage.Queries
	Runtime *biz.RuntimeDeps
	// Market is the market whose instruments are correlated; nil = the runtime's only market (typed error with
	// several).
	Market *exgmarket.MarketCtx
	Logger *zap.Logger
}

// CorrelationOptions configure CalcCorrelation: TimeFrames[0] is the kline timeframe, BatchSize the number
// of klines per window, RunEvery the interval between windows, OutType "csv" or an image, Out the directory.
type CorrelationOptions struct {
	Out        string
	OutType    string
	TimeFrames []string
	BatchSize  int
	RunEvery   string
}

func CalcCorrelation(opts CorrelationOptions, deps *CorrelationRuntimeDeps) *errs.Error {
	if deps == nil || deps.Queries == nil || deps.Runtime == nil || deps.Runtime.ConfigView() == nil ||
		deps.Runtime.Symbols == nil || deps.Runtime.Clock == nil {
		return errs.NewMsg(core.ErrBadConfig, "correlation runtime dependencies are required")
	}
	if deps.Logger == nil {
		deps.Logger = zap.NewNop()
	}
	return calcCorrelation(opts, deps)
}

func calcCorrelation(opts CorrelationOptions, deps *CorrelationRuntimeDeps) *errs.Error {
	if len(opts.TimeFrames) == 0 {
		return errs.NewMsg(errs.CodeParamRequired, "--timeframes is required")
	}
	if opts.BatchSize <= 1 {
		return errs.NewMsg(errs.CodeParamRequired, "--batch-size is required")
	}
	if opts.RunEvery == "" {
		return errs.NewMsg(errs.CodeParamRequired, "--run-every is required")
	}
	if opts.Out == "" {
		return errs.NewMsg(errs.CodeParamRequired, "--out is required")
	}
	var pairs []*orm.Instrument
	var err *errs.Error
	pairs, err = goods.RefreshPairList(&goods.FilterContext{
		Env: deps.Runtime.Env,
	}, deps.Runtime.Clock.TimeMS())
	if err != nil {
		return err
	}
	scope, scopeErr := ScopeMarkets(deps.Runtime.Markets, deps.Market, "correlation")
	if scopeErr != nil {
		return scopeErr
	}
	exsList := make([]*orm.Instrument, 0, len(pairs))
	for _, exs := range pairs {
		if deps.Runtime.Symbols.InMarket(exs, scope[0]) {
			exsList = append(exsList, exs)
		}
	}
	slices.SortFunc(exsList, func(a, b *orm.Instrument) int {
		if c := cmp.Compare(a.Symbol, b.Symbol); c != 0 {
			return c
		}
		return cmp.Compare(a.ID, b.ID)
	})
	tf := opts.TimeFrames[0]
	tfMSecs := int64(utils2.TFToSecs(tf) * 1000)
	gapTFMSecs := int64(utils2.TFToSecs(opts.RunEvery) * 1000)
	if tfMSecs <= 0 || gapTFMSecs <= 0 {
		return errs.NewMsg(errs.CodeParamInvalid, "invalid --timeframes or --run-every: %s, %s", tf, opts.RunEvery)
	}
	if int(gapTFMSecs/tfMSecs) < opts.BatchSize {
		return errs.NewMsg(errs.CodeParamInvalid, "run-every is too small for current batch-size and timeframe")
	}
	var startMs, endMS int64
	if timeRange := deps.Runtime.ConfigView().TimeRange; timeRange != nil {
		startMs, endMS = timeRange.StartMS, timeRange.EndMS
	} else {
		return errs.NewMsg(core.ErrBadConfig, "correlation time range is required")
	}
	klineNum := opts.BatchSize + 1
	pBar := cliui.NewPrgBar(int((endMS-startMs)/gapTFMSecs)+1, "Corr")
	defer pBar.Close()
	var csvRows [][]string
	codes := make([]string, 0, len(exsList))
	for _, exs := range exsList {
		codes = append(codes, exs.Base)
	}
	emptyRow := make(map[string]string)
	// make csv head; first avg corr for each code
	var head []string
	head = append(head, "date")
	emptyRow["date"] = "-"
	for _, id := range codes {
		emptyRow[id] = "-"
		head = append(head, id)
	}
	// detail corr for each pair
	for i, id := range codes {
		for j := i + 1; j < len(codes); j++ {
			key := fmt.Sprintf("%s/%s", id, codes[j])
			emptyRow[key] = "-"
			head = append(head, key)
		}
	}
	csvRows = append(csvRows, head)
	for {
		if startMs >= endMS {
			break
		}
		pBar.Add(1)
		// Calculate logarithmic rate of return
		names := make([]string, 0, len(exsList))
		dataArr := make([][]float64, 0, len(exsList))
		var lacks []string
		for i, exs := range exsList {
			var rows []*orm.DataSeries
			_, rows, err = ormSeries.On(deps.Queries).GetSeries(deps.Runtime.DataDeps().Context(), exs, tf, startMs, startMs+gapTFMSecs, klineNum, false)
			if err != nil {
				deps.Logger.Warn("get kline fail, skip", zap.String("code", exs.Symbol), zap.Error(err))
				continue
			}
			if len(rows) >= klineNum {
				prices := make([]float64, 0, len(rows))
				badRow := false
				for _, row := range rows {
					closeVal, err_ := row.CloseValue()
					if err_ != nil {
						deps.Logger.Warn("read close fail, skip", zap.String("code", exs.Symbol), zap.Error(err_))
						badRow = true
						break
					}
					prices = append(prices, closeVal)
				}
				if badRow {
					continue
				}
				names = append(names, codes[i])
				dataArr = append(dataArr, prices[:klineNum])
			} else {
				lacks = append(lacks, exs.Symbol)
			}
		}
		if len(lacks) > 0 {
			deps.Logger.Warn("skip no enough kline", zap.Time("dt", time.UnixMilli(startMs)), zap.Strings("codes", lacks))
		}
		dateStr := btime.ToDateStr(startMs, "20060102")
		startMs += gapTFMSecs
		if len(names) == 0 {
			continue
		}
		// Calculate the Pearson correlation matrix
		corrMat, avgs, err_ := corr.CalcCorrMat(klineNum, dataArr, true)
		if err_ != nil {
			return errs.New(errs.CodeRunTime, err_)
		}
		if opts.OutType == "csv" {
			row := make(map[string]string)
			for k, v := range emptyRow {
				row[k] = v
			}
			row["date"] = btime.ToDateStr(startMs, "2006-01-02 15:04")
			for i, id := range names {
				for j := i + 1; j < len(names); j++ {
					val := corrMat.At(i, j)
					key := fmt.Sprintf("%s/%s", id, names[j])
					row[key] = strconv.FormatFloat(val, 'f', 3, 64)
				}
				row[id] = strconv.FormatFloat(avgs[i], 'f', 3, 64)
			}
			arr := make([]string, 0, len(head))
			for _, name := range head {
				arr = append(arr, row[name])
			}
			csvRows = append(csvRows, arr)
		} else {
			imgData, err_ := corr.GenCorrImg(corrMat, dateStr, names, "", 0)
			if err_ != nil {
				return errs.New(errs.CodeRunTime, err_)
			}
			err = fsx.WriteFile(filepath.Join(opts.Out, dateStr+".png"), imgData)
			if err != nil {
				return err
			}
		}
	}
	if opts.OutType == "csv" {
		outName := fmt.Sprintf("corr_%s_every_%s.csv", tf, opts.RunEvery)
		return fsx.WriteCsvFile(filepath.Join(opts.Out, outName), csvRows, false)
	}
	return nil
}

type RunHistSeriesArgs struct {
	ExsList     []*orm.Instrument
	Start       int64
	End         int64
	ViewNextNum int // number of future bars to get
	TfWarms     map[string]int
	OnEnvEnd    func(evt *orm.DataSeries)
	VerCh       chan int // write -1 to exit;
	OnData      func(evt *orm.DataSeries, nexts []*orm.DataSeries)
}

type tfFuts struct {
	TF    string
	MSecs int64
	Futs  []*orm.DataSeries
}

// RunHistSeries replays OHLCV-shaped DataSeries within a specified time range for multiple symbols, supporting
// multiple timeFrames and returning n future min-timeframe events, using runtime-owned storage, exchange, clock,
// symbols, strategy state, and cancellation.
// 对多个品种回放指定时间范围的 DataSeries，支持多周期，支持返回未来 n 个最小周期事件。
func RunHistSeries(args *RunHistSeriesArgs, deps *biz.RuntimeDeps) *errs.Error {
	missing := make([]string, 0, 8)
	if deps.Core == nil {
		missing = append(missing, "core")
	}
	if deps.Clock == nil {
		missing = append(missing, "clock")
	}
	if deps.Config == nil || deps.Config.View() == nil {
		missing = append(missing, "config")
	}
	if deps.Market == nil {
		missing = append(missing, "market")
	}
	if deps.Symbols == nil {
		missing = append(missing, "symbols")
	}
	if deps.Storage == nil {
		missing = append(missing, "storage")
	}
	if deps.Strategies == nil {
		missing = append(missing, "strategies")
	}
	if deps.Markets.Len() == 0 {
		missing = append(missing, "markets")
	}
	if len(missing) > 0 {
		return errs.NewMsg(core.ErrBadConfig, "historical series runtime requires %s", strings.Join(missing, ", "))
	}
	return runHistSeries(args, deps)
}

func runHistSeries(args *RunHistSeriesArgs, runtimeDeps *biz.RuntimeDeps) *errs.Error {
	if args == nil {
		return errs.NewMsg(errs.CodeParamRequired, "historical series arguments are required")
	}
	if args.OnData == nil {
		return errs.NewMsg(errs.CodeParamRequired, "historical series callback is required")
	}
	if runtimeDeps == nil {
		return errs.NewMsg(core.ErrBadConfig, "historical series runtime dependencies are required")
	}
	dataDeps := runtimeDeps.DataDeps()
	logger := runtimeDeps.Logger()
	if args.VerCh == nil {
		args.VerCh = make(chan int, 5)
	}
	if cap(args.VerCh) == 0 {
		return errs.NewMsg(errs.CodeRunTime, "cap of VerCh should > 0")
	}
	var tfItems = make([]*tfFuts, 0, len(args.TfWarms))
	for tf := range args.TfWarms {
		tfItems = append(tfItems, &tfFuts{
			TF:    tf,
			MSecs: int64(utils2.TFToSecs(tf) * 1000),
		})
	}
	slices.SortFunc(tfItems, func(a, b *tfFuts) int {
		return int(a.MSecs - b.MSecs)
	})
	var tfIdxs = make(map[string]int)
	for i, it := range tfItems {
		tfIdxs[it.TF] = i
	}
	var futures = make(map[string][]*tfFuts)
	var lock deadlock.Mutex
	onItemBar := func(evt *orm.DataSeries) {
		if evt == nil {
			return
		}
		if args.ViewNextNum <= 0 || evt.IsWarmUp {
			args.OnData(evt, nil)
			return
		}
		lock.Lock()
		lv := tfIdxs[evt.TimeFrame]
		tfArr := futures[evt.Symbol()]
		lock.Unlock()
		state := tfArr[lv]
		state.Futs = append(state.Futs, evt)
		if lv == 0 && len(state.Futs) > args.ViewNextNum {
			old := state.Futs[0]
			state.Futs = state.Futs[1:]
			barEndMs := old.TimeMS + state.MSecs
			for i := len(tfIdxs) - 1; i > 0; i-- {
				big := tfArr[i]
				if len(big.Futs) > 0 && big.Futs[0].TimeMS+big.MSecs <= barEndMs {
					oldBig := big.Futs[0]
					big.Futs = big.Futs[1:]
					args.OnData(oldBig, big.Futs)
				}
			}
			args.OnData(old, state.Futs)
		}
	}
	var holds = make([]data.IHistDataFeeder, 0, len(args.ExsList))
	var skipWarms = make(map[string][2]int)
	var skips map[string][2]int
	for i, exs := range args.ExsList {
		tfList := make([]*tfFuts, 0, len(tfItems))
		for _, it := range tfItems {
			tfList = append(tfList, &tfFuts{
				TF:    it.TF,
				MSecs: it.MSecs,
				Futs:  make([]*orm.DataSeries, 0, args.ViewNextNum),
			})
		}
		futures[exs.Symbol] = tfList
		feeder, err := data.NewDBSeriesFeeder(dataDeps, exs, onItemBar, true)
		if err != nil {
			return err
		}
		holds = append(holds, feeder)
		feeder.SetEndMS(args.End)
		feeder.OnEnvEnd = func(evt *orm.DataSeries) {
			if args.OnEnvEnd != nil {
				args.OnEnvEnd(evt)
			}
		}
		feeder.SubTfs(colls.KeysOfMap(args.TfWarms), true)
		if runtimeDeps == nil || runtimeDeps.Markets.Len() == 0 {
			return errs.NewMsg(core.ErrBadConfig, "historical series runtime markets are required")
		}
		// each instrument downloads from the data venue of its own market
		exchange, err := runtimeDeps.Symbols.DataExchange(exs)
		if err != nil {
			return err
		}
		err = feeder.DownIfNeed(nil, exchange, nil)
		if err != nil {
			logger.Error("down kline fail", zap.String("code", exs.Symbol), zap.Error(err))
		}
		_, skips, err = feeder.WarmTfs(args.Start, args.TfWarms, nil)
		if err != nil {
			return err
		}
		for k, v := range skips {
			skipWarms[k] = v
		}
		feeder.SetSeek(args.Start)
		if i%10 == 0 {
			logger.Info("warm done", zap.Int("total", len(args.ExsList)), zap.Int("cur", i+1))
		}
	}
	if len(skipWarms) > 0 {
		logger.Warn("warm lacks", zap.String("items", data.StrWarmLacks(skipWarms)))
	}
	makeFeeders := func() []data.IHistFeeder {
		var feeders []data.IHistFeeder
		for _, feeder := range holds {
			feeders = append(feeders, feeder)
		}
		return feeders
	}
	err := datareplay.RunHistFeeders(dataDeps, makeFeeders, args.VerCh, nil)
	if args.OnEnvEnd != nil {
		args.OnEnvEnd(nil)
	}
	return err
}

type PairOrders struct {
	Symbol  string
	Orders  []*banexg.Order
	StartMS int64
	EndMS   int64
}

type ExgOrderSet struct {
	Account  string
	Name     string
	Market   string
	Data     map[string]*PairOrders
	path     string
	exchange banexg.Venue
	logger   *zap.Logger
	location *time.Location
}

// Path is the gob file the set persists to.
func (s *ExgOrderSet) Path() string { return s.path }

// Exchange is the runtime-bound trading venue the orders come from.
func (s *ExgOrderSet) Exchange() banexg.Venue { return s.exchange }

// NewExgOrderSet opens the persisted order cache owned by one
// runtime. The orders are those of the account's trading venue (an account
// without a broker yields the typed not-supported error); exgName and market
// default to that venue's identity and must match it when given.
func NewExgOrderSet(deps *biz.RuntimeDeps, account, exgName, market string) (*ExgOrderSet, *errs.Error) {
	if deps.Config == nil || deps.Config.DataDir() == "" || deps.Markets.Len() == 0 || deps.Core == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "runtime config, markets, and core are required")
	}
	if deps.AccountConfigs()[account] == nil {
		return nil, errs.NewMsg(errs.CodeParamInvalid, "account invalid: %s", account)
	}
	exchange, exgErr := deps.Markets.AccountExchange(account)
	if exgErr != nil {
		return nil, exgErr
	}
	info := exchange.Info()
	if exgName == "" {
		exgName = infoID(info)
	}
	if market == "" {
		market = infoMarket(info)
	}
	if err := validateOrderCacheIdentity(account, exgName, market); err != nil {
		return nil, err
	}
	if info == nil || info.ID != exgName || info.MarketType != market {
		return nil, errs.NewMsg(core.ErrBadConfig, "runtime exchange identity %q/%q does not match order cache %q/%q", infoID(info), infoMarket(info), exgName, market)
	}
	apiKey := deps.AccountConfigs()[account].Secret(exgName, deps.Core.EnvKind().String()).APIKey
	if len(apiKey) > 5 {
		apiKey = apiKey[:5]
	}
	if apiKey == "" {
		return nil, errs.NewMsg(errs.CodeParamRequired, "account API key is required: %s", account)
	}
	if err := validateOrderCacheSegment("API key prefix", apiKey); err != nil {
		return nil, err
	}
	orderDir := filepath.Join(deps.Config.DataDir(), "exgOrders")
	if err := fsx.EnsureDir(orderDir, 0755); err != nil {
		return nil, errs.New(errs.CodeIOWriteFail, err)
	}
	path := filepath.Join(orderDir, fmt.Sprintf("%s_%s_%s_%s.gob", exgName, market, account, apiKey))
	result := &ExgOrderSet{Account: account, Name: exgName, Market: market, Data: make(map[string]*PairOrders), path: path, exchange: exchange, logger: deps.Core.Log()}
	if _, statErr := os.Stat(path); statErr == nil {
		if err := fsx.DecodeGobFile(path, result); err != nil {
			return nil, err
		}
	} else if !os.IsNotExist(statErr) {
		return nil, errs.New(errs.CodeIOReadFail, statErr)
	}
	if result.Account != account || result.Name != exgName || result.Market != market {
		return nil, errs.NewMsg(core.ErrBadConfig, "order cache identity does not match requested account or exchange")
	}
	// Gob contains historical fields, but never gets authority to replace the
	// runtime-bound exchange or the cache path selected from current secrets.
	result.Account, result.Name, result.Market, result.path, result.exchange, result.logger = account, exgName, market, path, exchange, deps.Core.Log()
	result.location = deps.Config.Location()
	if result.Data == nil {
		result.Data = make(map[string]*PairOrders)
	}
	return result, nil
}

func validateOrderCacheIdentity(account, exgName, market string) *errs.Error {
	for _, item := range []struct{ label, value string }{
		{"account", account}, {"exchange", exgName}, {"market", market},
	} {
		if err := validateOrderCacheSegment(item.label, item.value); err != nil {
			return err
		}
	}
	return nil
}

func validateOrderCacheSegment(label, value string) *errs.Error {
	if value == "" || value == "." || value == ".." || filepath.Base(value) != value || strings.ContainsAny(value, `/\\`) {
		return errs.NewMsg(errs.CodeParamInvalid, "invalid order-cache %s: %q", label, value)
	}
	return nil
}

func infoID(info *banexg.ExgInfo) string {
	if info == nil {
		return ""
	}
	return info.ID
}

func infoMarket(info *banexg.ExgInfo) string {
	if info == nil {
		return ""
	}
	return info.MarketType
}

// Download 下载指定时间范围内的订单记录
func (s *ExgOrderSet) Download(startMS, endMS int64, pairs []string, force bool) *errs.Error {
	if len(pairs) == 0 {
		return errs.NewMsg(errs.CodeParamRequired, "pairs is required")
	}
	if startMS >= endMS || startMS <= 0 {
		return errs.NewMsg(errs.CodeParamInvalid, "startMS must < endMS")
	}
	curMS := btime.UTCStamp()
	startMS = max(startMS, curMS-int64(utils2.TFToSecs("1y")*1000))
	endMS = min(curMS-60000, endMS)

	// 检查每个交易对的本地数据范围
	var needSave = false
	for _, pair := range pairs {
		old, _ := s.Data[pair]
		if old == nil {
			old = &PairOrders{}
			s.Data[pair] = old
		}
		var oldStart, oldEnd = old.StartMS, old.EndMS
		if force && len(old.Orders) > 0 {
			oldStart = old.Orders[0].Timestamp
			oldEnd = old.Orders[len(old.Orders)-1].Timestamp + 1
		}

		var downloadRanges [][2]int64
		if oldStart == 0 {
			// 本地无数据，下载整个区间
			downloadRanges = append(downloadRanges, [2]int64{startMS, endMS})
		} else {
			// 检查是否需要下载前部分
			if startMS < oldStart {
				downloadRanges = append(downloadRanges, [2]int64{startMS, oldStart})
			}
			// 检查是否需要下载后部分
			if endMS > oldEnd {
				downloadRanges = append(downloadRanges, [2]int64{oldEnd, endMS})
			}
		}
		if len(downloadRanges) == 0 {
			continue
		}

		// 执行下载
		fetchBatch := func(isAlgo bool, start, end int64) *errs.Error {
			offsetMS := start
			limit := 500
			params := map[string]interface{}{
				banexg.ParamAccount: s.Account,
			}
			if isAlgo {
				params[banexg.ParamAlgoOrder] = true
			}
			fetcher, capErr := exgvenue.Require[banexg.OrderFetcher](s.exchange)
			if capErr != nil {
				return capErr
			}
			for offsetMS < end {
				newOrders, err := fetcher.FetchOrders(pair, offsetMS, limit, params)
				if err != nil {
					return err
				}
				if len(newOrders) == 0 {
					break
				}

				// 合并新订单到本地缓存
				old.Orders = append(old.Orders, newOrders...)
				offsetMS = newOrders[len(newOrders)-1].Timestamp + 1
				needSave = true

				location := s.location
				if location == nil {
					location = btime.DisplayLocation()
				}
				startStr := time.UnixMilli(start).In(location).Format(core.DefaultDateFmt)
				endStr := time.UnixMilli(end).In(location).Format(core.DefaultDateFmt)
				fields := []zap.Field{zap.String("pair", pair), zap.Bool("algo", isAlgo), zap.String("range", fmt.Sprintf("%s - %s", startStr, endStr)), zap.Int("num", len(newOrders))}
				if s.logger != nil {
					s.logger.Info("download orders", fields...)
				} else {
					log.Info("download orders", fields...)
				}
				if len(newOrders) < limit {
					break
				}
			}
			return nil
		}

		for _, r := range downloadRanges {
			if err := fetchBatch(false, r[0], r[1]); err != nil {
				return err
			}
			// 交易所不提供条件单历史查询时（CodeNotSupport）视为没有条件单，不中断普通订单下载
			if err := fetchBatch(true, r[0], r[1]); err != nil && err.Code != errs.CodeNotSupport {
				return err
			}
		}

		// 确保订单按时间排序
		if len(old.Orders) > 0 {
			sort.Slice(old.Orders, func(i, j int) bool {
				return old.Orders[i].Timestamp < old.Orders[j].Timestamp
			})
		}
		if old.StartMS == 0 || old.StartMS > startMS {
			old.StartMS = startMS
			needSave = true
		}
		if old.EndMS < endMS {
			old.EndMS = endMS
			needSave = true
		}
	}

	// 保存到本地文件
	if needSave {
		gob.Register(map[string]interface{}{})
		return fsx.EncodeGob(s.path, s)
	}
	return nil
}

// Get 获取指定时间范围和交易对的订单记录
func (s *ExgOrderSet) Get(startMS, endMS int64, pairs []string, botName string) (map[string][]*banexg.Order, *errs.Error) {
	if startMS >= endMS {
		return nil, errs.NewMsg(errs.CodeParamInvalid, "startMS must < endMS")
	}
	result := make(map[string][]*banexg.Order)

	// 如果未指定交易对，使用所有已缓存的交易对
	if len(pairs) == 0 {
		pairs = make([]string, 0, len(s.Data))
		for pair := range s.Data {
			pairs = append(pairs, pair)
		}
	}

	// 遍历每个交易对，提取符合时间范围的订单
	for _, pair := range pairs {
		obj, exists := s.Data[pair]
		if !exists {
			continue
		}
		orders := obj.Orders

		// 二分查找开始位置
		startIdx := sort.Search(len(orders), func(i int) bool {
			return orders[i].Timestamp >= startMS
		})

		// 二分查找结束位置
		endIdx := sort.Search(len(orders), func(i int) bool {
			return orders[i].Timestamp > endMS
		})

		if startIdx < endIdx {
			var exgOrders []*banexg.Order
			if botName != "" {
				for _, od := range orders[startIdx:endIdx] {
					if strings.HasPrefix(od.ClientOrderID, botName) {
						exgOrders = append(exgOrders, od)
					}
				}
			} else {
				exgOrders = orders[startIdx:endIdx]
			}
			result[pair] = exgOrders
		}
	}

	return result, nil
}

// KlineConsistencyDeps carries the dependencies of TestKLineConsistency,
// which checks the consistency of K-line data in dump files.
// It verifies:
// 1. Each K-line's time is within 1 minute of its row time
// 2. The interval between consecutive K-lines matches the timeframe
// 3. Reports any missing K-lines
type KlineConsistencyDeps struct {
	Queries *ormStorage.Queries
	Symbols *ormCatalog.Catalog
	// Market is the market the dump was recorded on: its symbols resolve inside it only. nil = look the symbol
	// up in every market of the catalog (Catalog.Resolve).
	Market   *exgmarket.MarketCtx
	Logger   *zap.Logger
	Location *time.Location
}

// registerConsistencyGobTypes registers the dump's concrete types with encoding/gob (whose registry is
// process-global) once.
var registerConsistencyGobTypes = sync.OnceFunc(func() {
	gob.Register(banexg.Kline{})
	gob.Register([]*orm.DumpRow{})
	gob.Register(banexg.MyTrade{})
	gob.Register(exgvenue.PutOrderRes{})
})

// TestKLineConsistency compares a dump against local stored
// bars. It never downloads missing data: the dump check must not mutate the
// database or reach an exchange while inspecting a prior live run.
func TestKLineConsistency(path string, deps KlineConsistencyDeps) error {
	if path == "" {
		return errors.New("dump path is required")
	}
	if deps.Queries == nil || deps.Symbols == nil {
		return errs.NewMsg(core.ErrBadConfig, "kline consistency queries and symbols are required")
	}
	if deps.Logger == nil {
		deps.Logger = zap.NewNop()
	}
	if deps.Location == nil {
		deps.Location = btime.HostLocation()
	}
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	defer file.Close()

	registerConsistencyGobTypes()
	dec := gob.NewDecoder(file)
	cc := &klineConsistencyCheck{deps: deps, gpKlines: make(map[string][]*banexg.Kline)}
	for {
		var rows []*orm.DumpRow
		err = dec.Decode(&rows)
		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return fmt.Errorf("decode dump file: %w", err)
		}
		for _, row := range rows {
			if row == nil {
				continue
			}
			if err = cc.handleRow(row); err != nil {
				return err
			}
		}
	}
	return cc.printStat()
}

// klineConsistencyCheck accumulates the dump's klines of one bot run until the next start-up row (or the end of
// the dump), then compares them with the stored bars.
type klineConsistencyCheck struct {
	deps     KlineConsistencyDeps
	gpKlines map[string][]*banexg.Kline // map[pair_tf]klines
	endMS    int64
	totalNum int
}

func (c *klineConsistencyCheck) formatTime(ms int64, layout string) string {
	return time.UnixMilli(ms).In(c.deps.Location).Format(layout)
}

// handleRow processes one dump row: a start-up row flushes and resets the run, other non-kline rows are
// printed, kline rows are collected per pair_tf key.
func (c *klineConsistencyCheck) handleRow(row *orm.DumpRow) error {
	if row.Type == orm.DumpStartUp {
		if err := c.printStat(); err != nil {
			return err
		}
		dateStr := c.formatTime(row.Time, core.DefaultDateFmt)
		c.deps.Logger.Info("bot start up", zap.String("date", dateStr))
		c.gpKlines = make(map[string][]*banexg.Kline)
		c.endMS = int64(0)
		c.totalNum = 0
		return nil
	} else if row.Type != orm.DumpKline {
		var err error
		dateStr := c.formatTime(row.Time, core.DefaultDateFmt+".000")
		valStr := "nil"
		if row.Val != nil {
			valStr, err = utils2.MarshalString(row.Val)
		}
		if err != nil {
			fmt.Printf("%s %s Err:%v\n", dateStr, row.Type, err)
		} else {
			fmt.Printf("%s %s %v\n", dateStr, row.Type, valStr)
		}
		return nil
	}
	var kline *banexg.Kline
	switch v := row.Val.(type) {
	case banexg.Kline:
		kline = &v
	case *banexg.Kline:
		kline = v
	default:
		fmt.Printf("Invalid K-line value type %T for row: %+v\n", row.Val, row)
		return nil
	}
	c.totalNum += 1
	c.endMS = row.Time

	envKeyArr := strings.Split(row.Key, "_")
	if len(envKeyArr) != 2 {
		fmt.Printf("Invalid K-line key %q\n", row.Key)
		return nil
	}
	symbol, tf := envKeyArr[0], envKeyArr[1]

	tfMSecs := int64(utils2.TFToSecs(tf)) * 1000
	timeDiff := float64(row.Time-kline.Time-tfMSecs) / 60000
	if timeDiff > 1 {
		fmt.Printf("K-line time (%d) differs from row time (%d) by more than 1 minute for symbol %s timeframe %s\n",
			kline.Time, row.Time, symbol, envKeyArr[1])
	}

	arr, _ := c.gpKlines[row.Key]
	c.gpKlines[row.Key] = append(arr, kline)
	return nil
}

func (c *klineConsistencyCheck) printStat() error {
	for key, arr := range c.gpKlines {
		if err := c.checkPair(key, arr); err != nil {
			return err
		}
	}
	fmt.Printf("total: %v, pairs: %d \n\n", c.totalNum, len(c.gpKlines))
	return nil
}

// checkPair compares the dump klines of one pair_tf key with the stored bars and prints the differences and
// the missing bar indexes on both sides.
func (c *klineConsistencyCheck) checkPair(key string, arr []*banexg.Kline) error {
	envKeyArr := strings.Split(key, "_")
	if len(envKeyArr) != 2 || len(arr) == 0 || c.endMS == 0 {
		return nil
	}
	endMS := c.endMS
	symbol, tf := envKeyArr[0], envKeyArr[1]
	tfMSecs := int64(utils2.TFToSecs(tf)) * 1000
	if tfMSecs <= 0 {
		return fmt.Errorf("invalid timeframe %q", tf)
	}
	var exs *orm.Instrument
	var symbolErr *errs.Error
	if c.deps.Market != nil {
		exs, symbolErr = c.deps.Symbols.ResolveIn(c.deps.Market, symbol)
	} else {
		exs, symbolErr = c.deps.Symbols.Resolve(symbol)
	}
	if symbolErr != nil {
		return symbolErr
	}
	startMS := arr[0].Time
	_, localBars, err2 := download.On(c.deps.Queries).GetOHLCV(exs, tf, startMS, endMS, 0, false)
	if err2 != nil {
		return err2
	}
	c.printKlineDiffs(key, arr, localBars)
	num := (endMS - startMS) / tfMSecs
	endDateStr := c.formatTime(endMS, core.DefaultDateFmt)
	startDateStr := c.formatTime(startMS, core.DefaultDateFmt)
	liveLacks := lackedBarIndexes(arr, startMS, tfMSecs, num)
	localLacks := lackedBarIndexes(localBars, startMS, tfMSecs, num)
	fmt.Printf("%s %s - %s, live: %v, local: %v\n",
		key, startDateStr, endDateStr, liveLacks, localLacks)
	return nil
}

// printKlineDiffs walks the stored bars against the dump klines and prints every bar whose fields differ by
// more than 1%.
func (c *klineConsistencyCheck) printKlineDiffs(key string, arr []*banexg.Kline, localBars []*banexg.Kline) {
	ida := 0
	ka := arr[0]
	for _, view := range localBars {
		if view.Time < ka.Time {
			continue
		}
		for view.Time > ka.Time && ida+1 < len(arr) {
			// 本地有K线，实盘无K线；
			ida += 1
			ka = arr[ida]
		}
		if view.Time > ka.Time {
			// 没有更多实盘K线
			break
		}
		// 时间相同，比较K线是否相同
		if fields := klineDiffFields(view, ka); len(fields) > 0 {
			curDateStr := c.formatTime(ka.Time, core.DefaultDateFmt)
			fmt.Printf("%s[%d] kline diff %s: %s\n", key, ida, curDateStr, strings.Join(fields, ", "))
		}
		ida += 1
		if ida < len(arr) {
			ka = arr[ida]
		} else {
			break
		}
	}
}

// klineDiffFields lists the fields whose relative difference between the stored bar and the dump kline exceeds 1%.
func klineDiffFields(view, ka *banexg.Kline) []string {
	openDiff := math.Abs(view.Open-ka.Open) / max(view.Open, ka.Open)
	highDiff := math.Abs(view.High-ka.High) / max(view.High, ka.High)
	lowDiff := math.Abs(view.Low-ka.Low) / max(view.Low, ka.Low)
	closeDiff := math.Abs(view.Close-ka.Close) / max(view.Close, ka.Close)
	volDiff := math.Abs(view.Volume-ka.Volume) / max(view.Volume, ka.Volume)
	infoDiff := math.Abs(view.BuyVolume-ka.BuyVolume) / max(view.BuyVolume, ka.BuyVolume)
	var fields []string
	if openDiff > 0.01 {
		fields = append(fields, fmt.Sprintf("open: %f - %f", view.Open, ka.Open))
	}
	if highDiff > 0.01 {
		fields = append(fields, fmt.Sprintf("high: %f - %f", view.High, ka.High))
	}
	if lowDiff > 0.01 {
		fields = append(fields, fmt.Sprintf("low: %f - %f", view.Low, ka.Low))
	}
	if closeDiff > 0.01 {
		fields = append(fields, fmt.Sprintf("close: %f - %f", view.Close, ka.Close))
	}
	if volDiff > 0.01 {
		fields = append(fields, fmt.Sprintf("vol: %f - %f", view.Volume, ka.Volume))
	}
	if infoDiff > 0.01 {
		fields = append(fields, fmt.Sprintf("info: %f - %f", view.BuyVolume, ka.BuyVolume))
	}
	return fields
}

// lackedBarIndexes returns the indexes in [0, num) that no bar covers.
func lackedBarIndexes(bars []*banexg.Kline, startMS, tfMSecs, num int64) []int {
	var flags = make([]int, num)
	for _, b := range bars {
		idx := int((b.Time - startMS) / tfMSecs)
		if idx >= 0 && idx < len(flags) {
			flags[idx] = 1
		}
	}
	var res = make([]int, 0, num)
	for i, f := range flags {
		if f == 0 {
			res = append(res, i)
		}
	}
	return res
}
