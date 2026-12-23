package archive

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"sync"
	"time"

	"github.com/banbox/banbot/exg/calendarsync"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/market/calendar"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/adjust"
	"github.com/banbox/banbot/orm/calendarstore"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/series"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/pkg/cliui"
	"github.com/banbox/banbot/pkg/colls"
	"github.com/banbox/banbot/pkg/fsx"
	"github.com/banbox/banbot/pkg/sysx"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/bex"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/utils"
	"github.com/sasha-s/go-deadlock"
	"go.uber.org/zap"
	"google.golang.org/protobuf/proto"
)

type ExportKlineJob struct {
	*orm.Instrument
	TimeFrame string
	StartMS   int64
	StopMS    int64
	HasInfo   bool
}

type ExportTask struct {
	jobs   []*ExportKlineJob
	exInfo *EXInfo
}

// KDataTransferDeps owns the runtime resources used by protobuf kline
// import/export. Symbols must contain the complete stored catalog referenced
// by the transfer configuration, not merely the configured trading pairs.
type KDataTransferDeps struct {
	Context       context.Context
	Storage       *storage.Storage
	Symbols       *catalog.Catalog
	Logger        *zap.Logger
	KlineOptions  *storage.KlineRuntimeOptions
	OnImportStage func(string)
}

const (
	ImportStageKline = "kline"
	ImportStageRange = "range"
)

// context is the transfer's cancellation context; the entry points (ExportKDataWithDeps, ImportDataWithDeps)
// reject deps without one, so every other helper may rely on it.
func (d KDataTransferDeps) context() context.Context { return d.Context }

func (d KDataTransferDeps) validate() *errs.Error {
	if d.Context == nil {
		return errs.NewMsg(core.ErrBadConfig, "data transfer context is required")
	}
	return nil
}

func (d KDataTransferDeps) logger() *zap.Logger {
	if d.Logger != nil {
		return d.Logger
	}
	return zap.NewNop()
}

func (d KDataTransferDeps) conn() (*storage.Queries, func(), *errs.Error) {
	if d.Storage == nil {
		return nil, nil, errs.NewMsg(core.ErrDbConnFail, "data transfer storage is required")
	}
	if d.Symbols == nil {
		return nil, nil, errs.NewMsg(core.ErrBadConfig, "data transfer symbol state is required")
	}
	q, conn, err := d.Storage.Conn(d.context())
	if err != nil {
		return nil, nil, err
	}
	q = catalog.On(q).WithSeriesCatalog(d.Symbols)
	if d.KlineOptions != nil {
		q = q.WithKlineRuntimeOptions(*d.KlineOptions)
	}
	return q, conn.Release, nil
}

const maxOutFSize = 1024 * 1024 * 1024

func ExportKDataWithDeps(configFile string, outputDir string, numWorkers int, deps KDataTransferDeps, pb *cliui.StagedPrg) (result *errs.Error) {
	if err := deps.validate(); err != nil {
		return err
	}
	cfg, err := config.GetExportConfig(configFile)
	if err != nil {
		return err
	}
	if HasExport(outputDir) {
		return errs.NewMsg(core.ErrBadConfig, ErrExportExists)
	}
	task, err := genExportTaskWithDeps(deps, cfg, pb)
	if err != nil {
		return err
	}

	_, statErr := os.Stat(outputDir)
	created := os.IsNotExist(statErr)
	before, _ := filepath.Glob(filepath.Join(outputDir, "*.dat"))
	if err_ := fsx.EnsureDir(outputDir, 0755); err_ != nil {
		return errs.New(errs.CodeIOWriteFail, err_)
	}
	// A failed export leaves no part of an archive behind, so the same folder can be used again.
	defer func() {
		if result != nil {
			removeExport(outputDir, before, created)
		}
	}()

	// 先导出辅助数据
	file, err_ := fsx.CreateNumFile(outputDir, "exInfo", "dat")
	if err_ != nil {
		return errs.New(errs.CodeIOWriteFail, err_)
	}
	err = dumpProto(task.exInfo, file)
	closeErr := file.Close()
	if err == nil && closeErr != nil {
		err = errs.New(errs.CodeIOWriteFail, closeErr)
	}
	if err != nil {
		return err
	}
	deps.logger().Info("export basic info ok")

	if err := runExportKlinesWithDeps(deps, task.jobs, outputDir, numWorkers, pb); err != nil {
		return err
	}
	files, _ := filepath.Glob(filepath.Join(outputDir, "kline*.dat"))
	// No marker is published for an empty or failed export.
	legacyInfo := EXInfo{Symbols: task.exInfo.Symbols}
	if err := validateTransferArchive(outputDir, &legacyInfo, files); err != nil {
		return errs.New(core.ErrBadConfig, err)
	}
	if err := writeTransferManifest(outputDir, files); err != nil {
		return errs.New(errs.CodeIOWriteFail, err)
	}
	return nil
}

// genExpAdjFactors exports the adjustment data of the instruments selected by the adj_factors section of the
// export config: the factor points and the corporate actions whose time is inside the section's time range.
func genExpAdjFactors(deps KDataTransferDeps, items []*config.MarketSymbolsRange) ([]*AdjFactorBlock, []*CorpActionBlock, *errs.Error) {
	var adjFactors []*AdjFactorBlock
	var corpActions []*CorpActionBlock
	ctx := deps.context()
	sess, release, err2 := deps.conn()
	if err2 != nil {
		return nil, nil, err2
	}
	defer release()

	for _, adjCfg := range items {
		startMS, stopMS, err_ := config.ParseTimeRange(adjCfg.TimeRange)
		if err_ != nil {
			return nil, nil, errs.New(errs.CodeRunTime, err_)
		}

		exchanges, markets := parseExgMarkets(deps.Symbols, adjCfg.Venue, adjCfg.Market)
		for _, exchange := range exchanges {
			for _, market := range markets {
				exsList, err := parseExSymbols(deps.Symbols, exchange, market, adjCfg.Symbols)
				if err != nil {
					return nil, nil, err
				}
				for _, exs := range exsList {
					facs, err_ := adjust.On(sess).GetAdjFactors(ctx, exs.ID)
					if err_ != nil {
						return nil, nil, errs.New(core.ErrDbReadFail, err_)
					}
					for _, f := range facs {
						if f.StartMs >= startMS && f.StartMs <= stopMS {
							adjFactors = append(adjFactors, &AdjFactorBlock{
								Sid:     f.Sid,
								SubId:   f.SubID,
								StartMs: f.StartMs,
								Factor:  f.Factor,
								Share:   f.Share,
							})
						}
					}
					// stopMS is inclusive here, like for the factor points above
					actions, err := adjust.On(sess).ListCorpActions(ctx, exs.ID, startMS, stopMS+1)
					if err != nil {
						return nil, nil, err
					}
					for _, act := range actions {
						corpActions = append(corpActions, &CorpActionBlock{Sid: act.Sid, ExMs: act.ExMS, Type: act.Type,
							Ratio: act.Ratio, Cash: act.Cash, Currency: act.Currency, PayMs: act.PayMS})
					}
				}
			}
		}
	}
	return adjFactors, corpActions, nil
}

// genExpCalendars exports the stored trading calendars (calendar_cov + calendar_day) the archive needs: those of
// the instruments selected by the calendars section of the export config and those of every instrument whose
// K-lines are exported, so that an archive is self-consistent. A calendar is exported with its whole stored
// coverage: a slice of it could not be merged into another database's coverage. Instruments that trade around
// the clock have no stored calendar.
func genExpCalendars(deps KDataTransferDeps, items []*config.MarketRange, extra map[int32]*orm.Instrument) ([]*CalendarSet, *errs.Error) {
	ids := make(map[string]bool)
	add := func(exs *orm.Instrument) {
		if exs != nil && !orm.Is24x7ID(exs.CalendarID) {
			ids[exs.CalendarID] = true
		}
	}
	for _, exs := range extra {
		add(exs)
	}
	for _, calCfg := range items {
		exchanges, markets := parseExgMarkets(deps.Symbols, calCfg.Venue, calCfg.Market)
		allowExgs := make(map[string]bool)
		for _, exchange := range exchanges {
			allowExgs[exchange] = true
		}
		for _, market := range markets {
			// The selector is a market label or a contract form ("" = every instrument).
			for _, exs := range deps.Symbols.SelectVenue("", market) {
				if !allowExgs[exs.Scope] {
					continue
				}
				add(exs)
			}
		}
	}
	if len(ids) == 0 {
		return nil, nil
	}
	calSess, release, err2 := deps.conn()
	if err2 != nil {
		return nil, err2
	}
	defer release()
	sorted := make([]string, 0, len(ids))
	for id := range ids {
		sorted = append(sorted, id)
	}
	sort.Strings(sorted)
	var calendars []*CalendarSet
	for _, id := range sorted {
		cov, err := calendarstore.On(calSess).GetCalendarCoverage(deps.context(), id)
		if err != nil {
			return nil, err
		}
		if cov == nil {
			deps.logger().Warn("calendar is not stored, skip export", zap.String("calendar", id))
			continue
		}
		days, err := calendarstore.On(calSess).GetCalendarDays(deps.context(), id, cov.From, cov.To)
		if err != nil {
			return nil, err
		}
		set := &CalendarSet{Id: cov.ID, Tz: cov.TZ, From: cov.From, To: cov.To, Source: cov.Source, Template: cov.Template,
			Days: make([]*CalendarDayBlock, 0, len(days))}
		for _, day := range days {
			set.Days = append(set.Days, &CalendarDayBlock{Date: day.Date, Sessions: calendarsync.EncodeCalendarSessions(day.Sessions), HalfDay: day.HalfDay})
		}
		calendars = append(calendars, set)
	}
	return calendars, nil
}

func genExportTaskWithDeps(deps KDataTransferDeps, cfg *config.ExportConfig, pb *cliui.StagedPrg) (*ExportTask, *errs.Error) {
	adjFactors, corpActions, err := genExpAdjFactors(deps, cfg.AdjFactors)
	if err != nil {
		return nil, err
	}

	jobs, exsBlockMap, err := genExportKlines(deps.Symbols, cfg.Klines, adjFactors)
	if err != nil {
		return nil, err
	}

	for _, act := range corpActions {
		if _, ok := exsBlockMap[act.Sid]; !ok {
			if exs := deps.Symbols.BySID(act.Sid); exs != nil {
				exsBlockMap[act.Sid] = exs
			}
		}
	}

	calendars, err := genExpCalendars(deps, cfg.Calendars, exsBlockMap)
	if err != nil {
		return nil, err
	}

	symbols := make([]*ExSymbolBlock, 0, len(exsBlockMap))
	for _, exs := range exsBlockMap {
		symbols = append(symbols, &ExSymbolBlock{
			Id:       exs.ID,
			Exchange: exs.Scope,
			Asset:    exs.Asset,
			Kind:     exs.Kind,
			Inverse:  exs.Inverse,
			Symbol:   exs.Symbol,
			ListMs:   exs.ListMs,
			DelistMs: exs.DelistMs,
			Combined: exs.Combined,
			AggRules: exs.AggRules,
		})
	}

	// Generate kHoles for each ExSymbol+TimeFrame combination
	kHoles, err := genExpKHoles(deps, jobs, pb)
	if err != nil {
		return nil, err
	}

	return &ExportTask{
		jobs: jobs,
		exInfo: &EXInfo{
			ArchiveVersion: transferArchiveVersion,
			Symbols:        symbols,
			KHoles:         kHoles,
			AdjFactors:     adjFactors,
			CorpActions:    corpActions,
			AdjVersion:     transferAdjVersion,
			Calendars:      calendars,
		},
	}, nil
}

func genExportKlines(symbols *catalog.Catalog, items []*config.MarketTFSymbolsRange, adjs []*AdjFactorBlock) ([]*ExportKlineJob, map[int32]*orm.Instrument, *errs.Error) {
	var tasks []*ExportKlineJob
	var exsResMap = make(map[int32]*orm.Instrument)

	// Default timeframes if not specified
	defaultTFs := make([]string, 0, len(orm.AggList))
	for _, agg := range orm.AggList {
		defaultTFs = append(defaultTFs, agg.TimeFrame)
	}

	// Process klines configuration
	for _, kCfg := range items {
		startMS, stopMS, err_ := config.ParseTimeRange(kCfg.TimeRange)
		if err_ != nil {
			return nil, nil, errs.New(errs.CodeRunTime, err_)
		}

		exchanges, markets := parseExgMarkets(symbols, kCfg.Venue, kCfg.Market)
		for _, exchange := range exchanges {
			hasInfo := bex.Supports[banexg.PriceSymbolCapability](exchange)
			for _, market := range markets {
				exsList, err := parseExSymbols(symbols, exchange, market, kCfg.Symbols)
				if err != nil {
					return nil, nil, err
				}

				timeframes := kCfg.TimeFrames
				if len(timeframes) == 0 {
					timeframes = defaultTFs
				}

				for _, exs := range exsList {
					exsResMap[exs.ID] = exs
					for _, tf := range timeframes {
						tasks = append(tasks, &ExportKlineJob{
							Instrument: exs,
							TimeFrame:  tf,
							StartMS:    startMS,
							StopMS:     stopMS,
							HasInfo:    hasInfo,
						})
					}
				}
			}
		}
	}

	if len(adjs) > 0 {
		allExSymbols := symbols.ListVenue("")
		for _, a := range adjs {
			// sub_id 0 is an ordinary instrument: its line names no contract
			for _, sid := range []int32{a.Sid, a.SubId} {
				if exs := allExSymbols[sid]; exs != nil {
					exsResMap[sid] = exs
				}
			}
		}
	}

	// Sort tasks by Exchange, Asset, Kind, TimeFrame (from large to small), Symbol
	sort.Slice(tasks, func(i, j int) bool {
		if tasks[i].Scope != tasks[j].Scope {
			return tasks[i].Scope < tasks[j].Scope
		}
		if tasks[i].Asset != tasks[j].Asset {
			return tasks[i].Asset < tasks[j].Asset
		}
		if tasks[i].Kind != tasks[j].Kind {
			return tasks[i].Kind < tasks[j].Kind
		}
		if tasks[i].TimeFrame != tasks[j].TimeFrame {
			// Sort timeframes from large to small
			iTFSecs := utils.TFToSecs(tasks[i].TimeFrame)
			jTFSecs := utils.TFToSecs(tasks[j].TimeFrame)
			if iTFSecs != jTFSecs {
				return iTFSecs > jTFSecs
			}
		}
		return tasks[i].Symbol < tasks[j].Symbol
	})
	return tasks, exsResMap, nil
}

func genExpKHoles(deps KDataTransferDeps, jobs []*ExportKlineJob, pb *cliui.StagedPrg) ([]*KHoleBlock, *errs.Error) {
	rangeMap := make(map[string]*config.TimeTuple)
	var kHoles []*KHoleBlock
	holeSess, release, err2 := deps.conn()
	if err2 != nil {
		return nil, err2
	}
	defer release()

	// Find min startMS and max stopMS for each ExSymbol+TimeFrame
	for _, task := range jobs {
		key := fmt.Sprintf("%d_%s", task.ID, task.TimeFrame)
		if r, exists := rangeMap[key]; exists {
			if task.StartMS < r.StartMS {
				r.StartMS = task.StartMS
			}
			if task.StopMS > r.EndMS {
				r.EndMS = task.StopMS
			}
			rangeMap[key] = r
		} else {
			rangeMap[key] = &config.TimeTuple{StartMS: task.StartMS, EndMS: task.StopMS}
		}
	}

	pBar := cliui.NewPrgBar(len(jobs), "kHoles")
	if pb != nil {
		pBar.PrgCbs = append(pBar.PrgCbs, func(done int, total int) {
			pb.SetProgress("holes", float64(done)/float64(total))
		})
	}
	defer pBar.Close()

	// Query kHoles for each ExSymbol+TimeFrame
	for _, task := range jobs {
		pBar.Add(1)
		key := fmt.Sprintf("%d_%s", task.ID, task.TimeFrame)
		r := rangeMap[key]
		ranges, err := series.On(holeSess).ListSRanges(deps.context(), task.ID, task.BarTable(task.TimeFrame), task.TimeFrame, r.StartMS, r.EndMS)
		if err != nil {
			return nil, errs.New(core.ErrDbReadFail, err)
		}
		if len(ranges) == 0 {
			continue
		}
		items := make([]int64, 0, len(ranges)/10)
		for _, rg := range ranges {
			if rg.HasData {
				continue
			}
			items = append(items, rg.StartMs, rg.StopMs)
		}
		if len(items) > 0 {
			kHoles = append(kHoles, &KHoleBlock{
				Sid:       task.ID,
				Timeframe: task.TimeFrame,
				Holes:     items,
			})
		}
	}
	return kHoles, nil
}

// parseExgMarkets expands an export selection: every scope when exgName is empty; the market selector (a market
// label or a contract form, see Catalog.SelectVenue) is passed on as configured, "" selecting everything.
func parseExgMarkets(symbols *catalog.Catalog, exgName, market string) ([]string, []string) {
	all := symbols.ListVenue("")
	exgSet := make(map[string]bool)
	for _, item := range all {
		exgSet[item.Scope] = true
	}
	exchanges := expandWildcard(exgName, colls.KeysOfMap(exgSet))
	return exchanges, []string{market}
}

func parseExSymbols(state *catalog.Catalog, exgName, market string, symbols []string) ([]*orm.Instrument, *errs.Error) {
	var exsList []*orm.Instrument
	exsMap := make(map[string]*orm.Instrument)
	for _, exs := range state.SelectVenue(exgName, market) {
		exsMap[exs.Symbol] = exs
	}
	if len(symbols) == 0 {
		exsList = make([]*orm.Instrument, 0, len(exsMap))
		for _, exs := range exsMap {
			exsList = append(exsList, exs)
		}
	} else {
		exsList = make([]*orm.Instrument, 0, len(symbols))
		for _, pair := range symbols {
			if exs, ok := exsMap[pair]; ok {
				exsList = append(exsList, exs)
			} else {
				return nil, errs.NewMsg(core.ErrBadConfig, "symbol not found: %s", pair)
			}
		}
	}
	return exsList, nil
}

// Helper function to expand wildcards
func expandWildcard(val string, allVals []string) []string {
	if val == "" {
		return allVals
	}
	return []string{val}
}

func exportKlines(sess *storage.Queries, ctx context.Context, task *ExportKlineJob, outDir string, file *os.File, pBar *cliui.PrgBar) (*os.File, *errs.Error) {
	tfMS := int64(utils.TFToSecs(task.TimeFrame)) * 1000
	if tfMS <= 0 {
		return file, errs.NewMsg(core.ErrBadConfig, "invalid export timeframe %s", task.TimeFrame)
	}
	pJob := pBar.NewJob(int((task.StopMS - task.StartMS) / tfMS))
	defer pJob.Done()
	fields, err_ := transferColumns(ctx, sess, task.BarFamily(), task.TimeFrame)
	if err_ != nil {
		return file, errs.New(core.ErrDbReadFail, err_)
	}
	for start := task.StartMS; start < task.StopMS; {
		if err := ctx.Err(); err != nil {
			return file, errs.New(errs.CodeRunTime, err)
		}
		rows, err := readTransferRows(ctx, sess, task, fields, start, 5000)
		if err != nil {
			return file, err
		}
		if len(rows) == 0 {
			break
		}
		block := &KlineBlock{ExsId: task.ID, Timeframe: task.TimeFrame}
		if err_ := encodeTransferBlock(block, fields, rows, series.On(sess).SeriesBackend()); err_ != nil {
			return file, errs.New(core.ErrMarshalFail, err_)
		}
		if file == nil {
			file, err_ = fsx.CreateNumFile(outDir, "kline", "dat")
			if err_ != nil {
				return nil, errs.New(errs.CodeIOWriteFail, err_)
			}
		}
		if err := dumpProto(block, file); err != nil {
			return file, err
		}
		pJob.Add(len(rows))
		next := rows[len(rows)-1].EndMS
		if next <= start {
			return file, errs.NewMsg(core.ErrBadConfig, "export made no progress")
		}
		start = next
		stat, err_ := file.Stat()
		if err_ != nil {
			return file, errs.New(errs.CodeIOWriteFail, err_)
		}
		if stat.Size() > maxOutFSize {
			if err_ := file.Close(); err_ != nil {
				return nil, errs.New(errs.CodeIOWriteFail, err_)
			}
			file = nil
		}
	}
	return file, nil
}

/*
Append
添加连续K线到末尾，如果中间缺失，则返回缺失的后面K线，创建新Block
*/
func (b *KlineBlock) Append(klines []*banexg.Kline, tfMSec int64, hasInfo bool) []*banexg.Kline {
	if len(klines) == 0 {
		return nil
	}
	if b.Start == 0 {
		// 为空时，允许第一个K线
		b.Start = klines[0].Time
		b.End = b.Start
	}
	for i, k := range klines {
		if b.End == k.Time {
			b.End = k.Time + tfMSec
			b.Open = append(b.Open, k.Open)
			b.High = append(b.High, k.High)
			b.Low = append(b.Low, k.Low)
			b.Close = append(b.Close, k.Close)
			b.Volume = append(b.Volume, k.Volume)
			if hasInfo {
				b.Info = append(b.Info, k.BuyVolume)
			}
		} else {
			return klines[i:]
		}
	}
	return nil
}

func (b *KlineBlock) Dump(file *os.File) *errs.Error {
	if len(b.Open) == 0 {
		return nil
	}
	err := dumpProto(b, file)
	if err == nil {
		b.Start = 0
		b.End = 0
		size := cap(b.Open)
		b.Open = make([]float64, 0, size)
		b.High = make([]float64, 0, size)
		b.Low = make([]float64, 0, size)
		b.Close = make([]float64, 0, size)
		b.Volume = make([]float64, 0, size)
		b.Info = make([]float64, 0, size)
	}
	return err
}

func dumpProto(b proto.Message, file io.Writer) *errs.Error {
	var err2 *errs.Error
	data, err := proto.Marshal(b)
	if err != nil {
		err2 = errs.New(core.ErrMarshalFail, err)
	} else {
		sizeBuf, err := sysx.IntToBytes(uint32(len(data)))
		if err != nil {
			err2 = errs.New(core.ErrRunTime, err)
		} else {
			if n, writeErr := file.Write(sizeBuf); writeErr != nil || n != len(sizeBuf) {
				err = writeErr
				if err == nil {
					err = io.ErrShortWrite
				}
				err2 = errs.New(errs.CodeIOWriteFail, err)
			} else {
				if n, writeErr := file.Write(data); writeErr != nil || n != len(data) {
					err = writeErr
					if err == nil {
						err = io.ErrShortWrite
					}
					err2 = errs.New(errs.CodeIOWriteFail, err)
				}
			}
		}
	}
	return err2
}

func runExportKlinesWithDeps(deps KDataTransferDeps, jobs []*ExportKlineJob, outputDir string, numWorkers int, pb *cliui.StagedPrg) *errs.Error {
	ctx, cancel := context.WithCancel(deps.context())
	defer cancel()
	numWorkers = min(len(jobs), max(1, numWorkers))

	// Create worker pool
	var wg sync.WaitGroup
	jobCh := make(chan *ExportKlineJob)
	errCh := make(chan error, 2*numWorkers+2)
	pBar := cliui.NewPrgBar(len(jobs)*core.StepTotal, "kline")
	if pb != nil {
		pBar.PrgCbs = append(pBar.PrgCbs, func(done int, total int) {
			pb.SetProgress("kline", float64(done)/float64(total))
		})
	}
	defer pBar.Close()

	for i := 0; i < numWorkers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var file *os.File
			sess, release, err := deps.conn()
			if err != nil {
				errCh <- fmt.Errorf("error get db session: %v", err.Short())
				cancel()
				return
			}
			defer func() {
				release()
				if file != nil {
					if closeErr := file.Close(); closeErr != nil {
						errCh <- closeErr
						cancel()
					}
				}
			}()

			for job := range jobCh {
				file, err = exportKlines(sess, ctx, job, outputDir, file, pBar)
				if err != nil {
					errCh <- fmt.Errorf("error exporting %s %s: %w", job.Symbol, job.TimeFrame, err)
					cancel()
					return
				}
			}
		}()
	}

	// Send jobs to workers
	go func() {
		defer close(jobCh)
		for _, job := range jobs {
			select {
			case <-ctx.Done():
				return
			case jobCh <- job:
			}
		}
	}()

	wg.Wait()
	deps.logger().Info("export kline done")

	// Check for errors
	select {
	case err_ := <-errCh:
		return errs.New(errs.CodeRunTime, err_)
	default:
		if ctx.Err() != nil {
			return errs.New(errs.CodeRunTime, ctx.Err())
		}
		return nil
	}
}

// ImportDataWithDeps imports an archive directory in four steps: read and validate the archive, import its
// symbol master with the factors, corporate actions and calendars, write the K-line blocks with a worker pool,
// and record the ranges the blocks covered.
func ImportDataWithDeps(dataDir string, numWorkers int, deps KDataTransferDeps, pb *cliui.StagedPrg) *errs.Error {
	if err := deps.validate(); err != nil {
		return err
	}
	if deps.KlineOptions == nil {
		return errs.NewMsg(core.ErrBadConfig, "data import kline runtime options are required")
	}
	parent := deps.context()
	if err := parent.Err(); err != nil {
		return errs.New(errs.CodeRunTime, err)
	}
	exInfo, err := readImportArchive(parent, dataDir)
	if err != nil {
		return err
	}
	idMap, err := importArchiveMeta(deps, exInfo)
	if err != nil {
		return err
	}
	files, err := listKlineFiles(dataDir)
	if err != nil {
		return err
	}
	if deps.OnImportStage != nil {
		deps.OnImportStage(ImportStageKline)
	}
	insRanges, err := importKlineFiles(parent, deps, pb, numWorkers, files, idMap)
	if err != nil {
		return err
	}
	if deps.OnImportStage != nil {
		deps.OnImportStage(ImportStageRange)
	}
	return recordImportedRanges(parent, deps, pb, insRanges)
}

// readImportArchive reads the archive header (exInfo1.dat) and checks it against the block files.
func readImportArchive(parent context.Context, dataDir string) (*EXInfo, *errs.Error) {
	exInfoPath := filepath.Join(dataDir, "exInfo1.dat")
	exInfoFile, err_ := os.Open(exInfoPath)
	if err_ != nil {
		return nil, errs.New(errs.CodeIOReadFail, err_)
	}
	defer exInfoFile.Close()

	exInfo := &EXInfo{}
	if err := readProtoMessage(exInfoFile, exInfo); err != nil {
		return nil, err
	}

	files, globErr := filepath.Glob(filepath.Join(dataDir, "kline*.dat"))
	if globErr != nil {
		return nil, errs.New(errs.CodeIOReadFail, globErr)
	}
	if err := validateTransferArchive(dataDir, exInfo, files); err != nil {
		return nil, errs.New(core.ErrBadConfig, err)
	}
	if err := parent.Err(); err != nil {
		return nil, errs.New(errs.CodeRunTime, err)
	}
	return exInfo, nil
}

// importArchiveMeta imports everything but the K-line blocks and returns the archive-to-local symbol id map.
func importArchiveMeta(deps KDataTransferDeps, exInfo *EXInfo) (map[int32]int32, *errs.Error) {
	if exInfo.ArchiveVersion > 0 {
		for _, item := range exInfo.Symbols {
			if old := deps.Symbols.Get(item.Exchange, item.Symbol); old != nil && (old.Combined != item.Combined || old.AggRules != item.AggRules) {
				return nil, errs.NewMsg(core.ErrBadConfig, "symbol metadata conflict for %s", item.Symbol)
			}
		}
	}
	idMap, err := importSymbolsWithDeps(deps, exInfo.Symbols)
	if err != nil {
		return nil, err
	}
	if len(exInfo.AdjFactors) > 0 && exInfo.AdjVersion != transferAdjVersion {
		// Factors of older archives are ratios between adjacent segments. Read as cumulative factors they would
		// adjust prices wrongly, so they are left out: rebuild them with a factor sync or the roll calculator.
		deps.logger().Warn("archive holds adjustment factors of an older meaning, not imported",
			zap.Int("num", len(exInfo.AdjFactors)), zap.Uint32("adj_version", exInfo.AdjVersion))
	} else if err = importAdjFactorsWithDeps(deps, idMap, exInfo.AdjFactors); err != nil {
		return nil, err
	}
	if err = importCorpActionsWithDeps(deps, idMap, exInfo.CorpActions); err != nil {
		return nil, err
	}
	if err = importCalendarsWithDeps(deps, exInfo.Calendars); err != nil {
		return nil, err
	}
	return idMap, nil
}

// listKlineFiles returns the K-line block files of the archive directory.
func listKlineFiles(dataDir string) ([]string, *errs.Error) {
	files, err_ := filepath.Glob(filepath.Join(dataDir, "kline*.dat"))
	if err_ != nil {
		return nil, errs.New(errs.CodeIOReadFail, err_)
	}
	if len(files) == 0 {
		return nil, errs.NewMsg(core.ErrBadConfig, "no .dat files found in directory: %s", dataDir)
	}
	return files, nil
}

// importedRanges collects, per instrument and timeframe, the time ranges of the imported blocks.
type importedRanges struct {
	mu     deadlock.Mutex
	ranges map[int32]map[string][]orm.MSRange
}

func (r *importedRanges) add(sid int32, tf string, start, end int64) {
	if start <= 0 || end <= start {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	tfMap := r.ranges[sid]
	if tfMap == nil {
		tfMap = make(map[string][]orm.MSRange)
		r.ranges[sid] = tfMap
	}
	tfMap[tf] = append(tfMap[tf], orm.MSRange{Start: start, Stop: end})
}

// importKlineFiles writes the K-line blocks of files with numWorkers workers (one file per worker at a time)
// and returns the ranges they covered. The first worker error cancels the rest and is returned.
func importKlineFiles(parent context.Context, deps KDataTransferDeps, pb *cliui.StagedPrg, numWorkers int,
	files []string, idMap map[int32]int32) (*importedRanges, *errs.Error) {
	numWorkers = max(1, numWorkers)
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	pBar := cliui.NewPrgBar(len(files)*core.StepTotal, "kLine")
	if pb != nil {
		pBar.PrgCbs = append(pBar.PrgCbs, func(done int, total int) {
			pb.SetProgress("kline", float64(done)/float64(total))
		})
	}
	defer pBar.Close()
	imp := &klineImport{
		deps: deps, idMap: idMap, ctx: ctx, cancel: cancel, pBar: pBar,
		errCh: make(chan error, numWorkers+2),
		got:   &importedRanges{ranges: make(map[int32]map[string][]orm.MSRange)},
	}

	var wg sync.WaitGroup
	taskCh := make(chan string)
	for i := 0; i < numWorkers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for path := range taskCh {
				if ctx.Err() != nil {
					return
				}
				imp.runFile(path)
			}
		}()
	}

	// Send the files to the workers
	go func() {
		defer close(taskCh)
		for _, filePath := range files {
			select {
			case <-ctx.Done():
				return
			case taskCh <- filePath:
			}
		}
	}()

	wg.Wait()
	return imp.result()
}

// klineImport is the state shared by the workers of one importKlineFiles run: the first failure is sent to errCh
// and cancels the others.
type klineImport struct {
	deps   KDataTransferDeps
	idMap  map[int32]int32
	ctx    context.Context
	cancel context.CancelFunc
	pBar   *cliui.PrgBar
	errCh  chan error
	got    *importedRanges
}

// fail reports the first failure of a worker and stops the run.
func (m *klineImport) fail(err error) {
	m.errCh <- err
	m.cancel()
}

// result is the imported ranges, or the first reported failure, or the cancellation of the run.
func (m *klineImport) result() (*importedRanges, *errs.Error) {
	select {
	case workerErr := <-m.errCh:
		var typedErr *errs.Error
		if errors.As(workerErr, &typedErr) {
			return nil, errs.New(typedErr.Code, workerErr)
		}
		return nil, errs.New(errs.CodeRunTime, workerErr)
	default:
	}
	if m.ctx.Err() != nil {
		return nil, errs.New(errs.CodeRunTime, m.ctx.Err())
	}
	return m.got, nil
}

// runFile imports the blocks of one archive file on its own db session.
func (m *klineImport) runFile(path string) {
	file, err_ := os.Open(path)
	pJob := m.pBar.NewJob(300)
	defer pJob.Done()
	if err_ != nil {
		m.fail(fmt.Errorf("error opening file %s: %w", path, err_))
		return
	}
	defer file.Close()
	sess, release, err := m.deps.conn()
	if err != nil {
		m.fail(fmt.Errorf("error get db session: %w", err))
		return
	}
	defer release()

	for {
		if m.ctx.Err() != nil {
			return
		}
		block := KlineBlock{}
		err = readProtoMessage(file, &block)
		if err != nil {
			m.fail(fmt.Errorf("error reading block from %s: %w", path, err))
			return
		}
		if len(block.Open) == 0 && len(block.Series) == 0 {
			break
		}
		pJob.Add(1)
		if blockErr := m.importBlock(sess, &block); blockErr != nil {
			m.fail(blockErr)
			return
		}
		select {
		case <-m.ctx.Done():
			return
		default:
		}
	}
}

// importBlock maps the archive symbol id, stores the block's bars and records their ranges.
func (m *klineImport) importBlock(sess *storage.Queries, block *KlineBlock) error {
	sid, mapped := m.idMap[block.ExsId]
	if !mapped || sid <= 0 {
		return fmt.Errorf("unknown archive symbol id %d", block.ExsId)
	}
	if err := importKlines(sess, m.ctx, sid, block); err != nil {
		return fmt.Errorf("error importing klines for symbol %d: %w", block.ExsId, err)
	}
	rows, _, _, decodeErr := decodeTransferBlock(block, sid)
	if decodeErr != nil {
		return decodeErr
	}
	for _, row := range rows {
		m.got.add(sid, block.Timeframe, row.TimeMS, row.EndMS)
	}
	return nil
}

// recordImportedRanges records the ranges the imported blocks covered in sranges and marks the holes between
// the blocks and next to data that was already stored.
func recordImportedRanges(ctx context.Context, deps KDataTransferDeps, pb *cliui.StagedPrg, imported *importedRanges) *errs.Error {
	// Large imports can outlive a server-side connection. Acquire a fresh
	// connection for range metadata after all worker writes have completed.
	sess, release, err := deps.conn()
	if err != nil {
		return err
	}
	defer release()

	itemNum := 0
	for _, tfMap := range imported.ranges {
		itemNum += len(tfMap)
	}
	pBar := cliui.NewPrgBar(itemNum, "kRange")
	if pb != nil {
		pBar.PrgCbs = append(pBar.PrgCbs, func(done int, total int) {
			pb.SetProgress("range", float64(done)/float64(total))
		})
	}
	defer pBar.Close()
	for sid, tfMap := range imported.ranges {
		for tf, rawRanges := range tfMap {
			if err := ctx.Err(); err != nil {
				return errs.New(errs.CodeRunTime, err)
			}
			newRanges := orm.MergeMSRanges(rawRanges)
			if len(newRanges) == 0 {
				pBar.Add(1)
				continue
			}
			newStart, newEnd := newRanges[0].Start, newRanges[len(newRanges)-1].Stop
			oldStart, oldEnd := series.On(sess).GetKlineRange(ctx, sid, tf)

			// sranges replaces kinfo/khole: record imported data ranges (non-contiguous allowed).
			for _, r := range newRanges {
				if err := series.On(sess).UpdateSRanges(ctx, sid, series.On(sess).BarTable(sid, tf), tf, r.Start, r.Stop, true); err != nil {
					return errs.New(core.ErrDbExecFail, err)
				}
			}
			// Scan the whole imported span to record holes (including gaps between non-contiguous blocks).
			if err := series.On(sess).UpdateKHoles(ctx, sid, tf, newStart, newEnd, false); err != nil {
				return err
			}

			// If new data is disjoint from existing data, mark holes in the gap between them.
			if oldStart > 0 && oldEnd > 0 && (newEnd < oldStart || newStart > oldEnd) {
				if err := series.On(sess).UpdateKHoles(ctx, sid, tf, min(newStart, oldStart), max(newEnd, oldEnd), false); err != nil {
					return err
				}
			}
			pBar.Add(1)
		}
	}
	return nil
}

func readProtoMessage(file *os.File, msg proto.Message) *errs.Error {
	// 读取消息大小
	sizeBuf := make([]byte, 4)
	if _, err := io.ReadFull(file, sizeBuf); err != nil {
		if err == io.EOF {
			return nil
		}
		return errs.New(errs.CodeIOReadFail, err)
	}
	size := binary.LittleEndian.Uint32(sizeBuf)
	if size == 0 {
		return errs.NewMsg(errs.CodeIOReadFail, "zero-length archive frame")
	}

	// 读取消息内容
	msgBuf := make([]byte, size)
	if _, err := io.ReadFull(file, msgBuf); err != nil {
		return errs.New(errs.CodeIOReadFail, err)
	}

	// 解析消息
	if err := proto.Unmarshal(msgBuf, msg); err != nil {
		return errs.New(errs.CodeUnmarshalFail, err)
	}

	return nil
}

func importKlines(sess *storage.Queries, ctx context.Context, sid int32, block *KlineBlock) *errs.Error {
	if sid <= 0 {
		return errs.NewMsg(core.ErrBadConfig, "import target sid must be positive")
	}
	rows, fields, quest, err := decodeTransferBlock(block, sid)
	if err != nil {
		return errs.New(core.ErrBadConfig, err)
	}
	if err := ctx.Err(); err != nil {
		return errs.New(errs.CodeRunTime, err)
	}
	fam := series.On(sess).BarFamilyOf(sid)
	fields = alignTransferFields(fam, len(block.Series) == 0, rows, fields)
	if err := ensureTransferColumns(ctx, sess, fam, block.Timeframe, fields, quest); err != nil {
		return errs.New(core.ErrDbExecFail, err)
	}
	for start := 0; start < len(rows); {
		end := start + 1
		for end < len(rows) && end-start < 1000 && rows[end].TimeMS == rows[end-1].EndMS {
			end++
		}
		if err := ctx.Err(); err != nil {
			return errs.New(errs.CodeRunTime, err)
		}
		count, err := series.On(sess).Insert(ctx, series.InsertRequest{TimeFrame: block.Timeframe, Sid: sid, Rows: rows[start:end]})
		if count > 0 && sess.Options != nil && sess.Options.OnWriteRecords != nil && series.On(sess).SeriesBackend().WriteCounted(err != nil) {
			sess.Options.OnWriteRecords(count)
		}
		if err != nil {
			return err
		}
		start = end
	}
	return nil
}

func importSymbolsWithDeps(deps KDataTransferDeps, items []*ExSymbolBlock) (map[int32]int32, *errs.Error) {
	olds := deps.Symbols.ListVenue("")
	idMap := make(map[int32]int32)
	var addItems []*ExSymbolBlock
	var addExs []*orm.Instrument
	oldMap := make(map[string]*orm.Instrument)
	for _, old := range olds {
		oldMap[old.Key()] = old
	}
	for _, it := range items {
		key := instrumentFromBlock(it).Key()
		if old, ok := oldMap[key]; ok {
			if it.Combined != old.Combined || it.AggRules != old.AggRules {
				return nil, errs.NewMsg(core.ErrBadConfig, "symbol metadata conflict for %s", it.Symbol)
			}
			idMap[it.Id] = old.ID
		} else {
			addItems = append(addItems, it)
			addExs = append(addExs, instrumentFromBlock(it))
		}
	}
	if len(addExs) > 0 {
		q, release, err := deps.conn()
		if err != nil {
			return nil, err
		}
		defer release()
		adds := make([]*orm.Instrument, 0, len(addExs))
		for _, item := range addExs {
			adds = append(adds, item.Clone())
		}
		if _, err := catalog.On(q).AddInstruments(deps.context(), adds); err != nil {
			return nil, errs.New(core.ErrDbExecFail, err)
		}
		deps.logger().Info("symbols import ok", zap.Int("num", len(addExs)))
		for i, exs := range addExs {
			stored := deps.Symbols.Get(exs.Scope, exs.Symbol)
			if stored == nil || stored.ID == 0 {
				return nil, errs.NewMsg(errs.CodeRunTime, "add ExSymbol fail: %v", exs.Symbol)
			}
			idMap[addItems[i].Id] = stored.ID
		}
	}
	return idMap, nil
}

// transferAdjVersion is the meaning of AdjFactorBlock.factor an archive is written with: 1 = cumulative backward
// factor.
const transferAdjVersion = 1

// importAdjFactorsWithDeps merges archived factor points without replacing anything stored. The line of an
// ordinary instrument (sub_id 0) is append-only: only points later than its newest stored point are added, and
// archived points that disagree with the stored line are logged. Points of a roll table are added when their
// key is not stored yet.
func importAdjFactorsWithDeps(deps KDataTransferDeps, idMap map[int32]int32, items []*AdjFactorBlock) *errs.Error {
	if len(items) == 0 {
		return nil
	}
	adjSess, release, err2 := deps.conn()
	if err2 != nil {
		return err2
	}
	defer release()
	idArr := make(map[int32][]*orm.AdjFactor)
	for _, it := range items {
		sid, ok := idMap[it.Sid]
		if !ok {
			return errs.NewMsg(errs.CodeRunTime, "sid unknown: %v", it.Sid)
		}
		subID := int32(0)
		if it.SubId != 0 {
			if subID, ok = idMap[it.SubId]; !ok {
				return errs.NewMsg(errs.CodeRunTime, "subId unknown: %v", it.SubId)
			}
		}
		idArr[sid] = append(idArr[sid], &orm.AdjFactor{Sid: sid, SubID: subID, StartMs: it.StartMs, Factor: it.Factor,
			Share: adjust.NormShare(it.Share)})
	}
	addNum := 0
	defer func() { deps.logger().Info("adjFactors import ok", zap.Int("num", addNum)) }()
	for sid, arr := range idArr {
		olds, err := adjust.On(adjSess).GetAdjFactors(deps.context(), sid)
		if err != nil {
			return errs.New(core.ErrDbReadFail, err)
		}
		continuous := false
		known := make(map[string]bool, len(olds))
		for _, old := range olds {
			continuous = continuous || old.SubID != 0
			known[fmt.Sprintf("%d:%d", old.SubID, old.StartMs)] = true
		}
		var adds []adjust.AddAdjFactorsParams
		var points []orm.AdjPoint
		for _, item := range arr {
			continuous = continuous || item.SubID != 0
			points = append(points, orm.AdjPoint{StartMS: item.StartMs, Factor: item.Factor, Share: item.Share})
			if !known[fmt.Sprintf("%d:%d", item.SubID, item.StartMs)] {
				adds = append(adds, adjust.AddAdjFactorsParams{Sid: sid, SubID: item.SubID, StartMs: item.StartMs,
					Factor: item.Factor, Share: item.Share})
			}
		}
		if !continuous {
			res, err := adjust.On(adjSess).AppendAdjFactors(deps.context(), sid, points)
			if err != nil {
				return err
			}
			for _, c := range res.Conflicts {
				deps.logger().Warn("archived adjustment factor disagrees with the stored line, kept the stored one",
					zap.Int32("sid", sid), zap.String("conflict", c.String()))
			}
			addNum += len(res.Added)
			continue
		}
		if len(adds) > 0 {
			if _, err_ := adjust.On(adjSess).AddAdjFactors(deps.context(), adds); err_ != nil {
				return errs.New(core.ErrDbExecFail, err_)
			}
			addNum += len(adds)
		}
	}
	return nil
}

// importCorpActionsWithDeps adds the archived corporate actions that are not stored yet. A stored action, also
// a removed one, is never replaced by the archive.
func importCorpActionsWithDeps(deps KDataTransferDeps, idMap map[int32]int32, items []*CorpActionBlock) *errs.Error {
	if len(items) == 0 {
		return nil
	}
	sess, release, err := deps.conn()
	if err != nil {
		return err
	}
	defer release()
	bySid := make(map[int32][]*orm.CorpAction)
	for _, it := range items {
		sid, ok := idMap[it.Sid]
		if !ok {
			return errs.NewMsg(errs.CodeRunTime, "sid unknown: %v", it.Sid)
		}
		bySid[sid] = append(bySid[sid], &orm.CorpAction{Sid: sid, ExMS: it.ExMs, Type: it.Type, Ratio: it.Ratio,
			Cash: it.Cash, Currency: it.Currency, PayMS: it.PayMs})
	}
	addNum := 0
	for sid, arr := range bySid {
		if err_ := series.On(sess).SeriesBackend().AwaitTableWal(deps.context(), sess, storage.CorpActionTableQ, fmt.Sprintf("sid=%d", sid)); err_ != nil {
			return storage.NewDbErr(core.ErrDbReadFail, err_)
		}
		rows, err_ := adjust.On(sess).ListCorpActionRows(deps.context(), sid, 0, 0)
		if err_ != nil {
			return storage.NewDbErr(core.ErrDbReadFail, err_)
		}
		stored := make(map[orm.CorpActionKey]bool, len(rows))
		for _, row := range rows {
			stored[row.Key()] = true
		}
		var adds []*orm.CorpAction
		for _, item := range arr {
			if !stored[item.Key()] {
				adds = append(adds, item)
			}
		}
		n, err := adjust.On(sess).SaveCorpActions(deps.context(), adds)
		if err != nil {
			return err
		}
		addNum += n
	}
	deps.logger().Info("corpActions import ok", zap.Int("num", addNum))
	return nil
}

// importCalendarsWithDeps merges archived calendars into the calendar_cov / calendar_day tables without
// replacing anything stored: a calendar that is not stored yet is written as archived, and for a stored one only
// the dates before and after its coverage are added. A calendar whose time zone or session template differs from
// the stored one is skipped with a warning (the stored calendar is what the local instruments were synced with).
func importCalendarsWithDeps(deps KDataTransferDeps, cals []*CalendarSet) *errs.Error {
	if len(cals) == 0 {
		return nil
	}
	calSess, release, err2 := deps.conn()
	if err2 != nil {
		return err2
	}
	defer release()
	ctx := deps.context()
	for _, cal := range cals {
		if cal == nil || orm.Is24x7ID(cal.Id) {
			continue
		}
		days := make([]calendar.Day, 0, len(cal.Days))
		for _, item := range cal.Days {
			sessions, decodeErr := calendarsync.DecodeCalendarSessions(item.Sessions)
			if decodeErr != nil {
				return errs.New(core.ErrBadConfig, fmt.Errorf("calendar %s day %d: %w", cal.Id, item.Date, decodeErr))
			}
			days = append(days, calendar.Day{Date: item.Date, Sessions: sessions, HalfDay: item.HalfDay})
		}
		cov, err := calendarstore.On(calSess).GetCalendarCoverage(ctx, cal.Id)
		if err != nil {
			return err
		}
		type span struct{ from, to int32 }
		var parts []span
		switch {
		case cov == nil:
			parts = []span{{cal.From, cal.To}}
		case cov.TZ != cal.Tz || cov.Template != cal.Template:
			deps.logger().Warn("skip calendar import: time zone or session template differs from the stored calendar",
				zap.String("calendar", cal.Id))
			continue
		default:
			if cal.From < cov.From {
				parts = append(parts, span{cal.From, min(cal.To, calendarPrevDate(cov.From))})
			}
			if cal.To > cov.To {
				parts = append(parts, span{max(cal.From, calendarNextDate(cov.To)), cal.To})
			}
		}
		added := 0
		for _, part := range parts {
			if part.from > part.to {
				continue
			}
			up := &calendarsync.CalendarUpdate{ID: cal.Id, TZ: cal.Tz, Source: cal.Source, Template: cal.Template, From: part.from, To: part.to}
			for _, day := range days {
				if day.Date >= part.from && day.Date <= part.to {
					up.Days = append(up.Days, day)
				}
			}
			if _, err = calendarstore.On(calSess).SaveCalendar(ctx, up); err != nil {
				// A range that does not touch the stored coverage cannot be merged: keep what is stored.
				deps.logger().Warn("skip calendar import range", zap.String("calendar", cal.Id),
					zap.Int32("from", part.from), zap.Int32("to", part.to), zap.String("err", err.Short()))
				continue
			}
			added += len(up.Days)
		}
		if added > 0 {
			deps.logger().Info("import calendar", zap.String("calendar", cal.Id), zap.Int("days", added))
		}
	}
	return nil
}

func calendarShiftDate(date int32, days int) int32 {
	t := time.Date(int(date/10000), time.Month(date/100%100), int(date%100), 0, 0, 0, 0, time.UTC).AddDate(0, 0, days)
	return int32(t.Year()*10000 + int(t.Month())*100 + t.Day())
}

func calendarPrevDate(date int32) int32 { return calendarShiftDate(date, -1) }

func calendarNextDate(date int32) int32 { return calendarShiftDate(date, 1) }

// archiveMarketKinds reads the market-type strings of archives written before ExSymbolBlock carried asset, kind
// and inverse (their instruments are of the default asset class).
var archiveMarketKinds = map[string]struct {
	kind    string
	inverse bool
}{
	banexg.MarketSpot: {orm.KindSpot, false}, banexg.MarketMargin: {orm.KindSpot, false},
	banexg.MarketLinear: {orm.KindPerp, false}, banexg.MarketInverse: {orm.KindPerp, true},
	banexg.MarketOption: {orm.KindOption, false},
}

// instrumentFromBlock is the identity an archive block describes. Exchange carries the scope; archives written
// before the instrument master carry the listing exchange in ExgReal instead.
func instrumentFromBlock(it *ExSymbolBlock) *orm.Instrument {
	scope := it.Exchange
	if it.ExgReal != "" {
		scope = it.ExgReal
	}
	asset, kind, inverse := it.Asset, it.Kind, it.Inverse
	if kind == "" {
		form := archiveMarketKinds[it.Market]
		kind, inverse = form.kind, form.inverse
	}
	item := &orm.Instrument{Scope: scope, Symbol: it.Symbol, Asset: asset, Kind: kind, Inverse: inverse,
		ListMs: it.ListMs, DelistMs: it.DelistMs, Combined: it.Combined, AggRules: it.AggRules}
	item.Normalize()
	return item
}

// ErrExportExists is the refusal of an export into a folder that already holds an archive.
const ErrExportExists = "export output already contains an archive; use a fresh directory"

// HasExport reports whether dir already holds an exported archive (or the leftover of one).
func HasExport(dir string) bool {
	_, err := os.Stat(filepath.Join(dir, "exInfo1.dat"))
	return err == nil
}

// removeExport deletes the archive files a failed export added to dir (those not in before), and dir itself when
// the export created it and nothing else is left in it.
func removeExport(dir string, before []string, created bool) {
	files, _ := filepath.Glob(filepath.Join(dir, "*.dat"))
	for _, file := range files {
		if !slices.Contains(before, file) {
			_ = os.Remove(file)
		}
	}
	if created {
		_ = os.Remove(dir)
	}
}
