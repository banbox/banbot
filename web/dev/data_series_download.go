package dev

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"strconv"
	"strings"
	"time"

	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/web/base"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	utils2 "github.com/banbox/banexg/utils"
	"github.com/gofiber/fiber/v2"
	"go.uber.org/zap"
)

const (
	seriesDownloadMaxSpan = 366 * 24 * time.Hour
	seriesDownloadMaxBars = 100_000
	seriesDownloadTimeout = 10 * time.Minute
	seriesDownloadBusy    = "another task is running, please wait"
)

type seriesDownloadArgs struct {
	Source    string `json:"source"`
	TimeFrame string `json:"timeframe"`
	SID       int32  `json:"sid"`
	StartMS   int64  `json:"start_ms"`
	EndMS     int64  `json:"end_ms"`
	Key       string `json:"idempotency_key"`
}

func seriesDownloadAvailable(deps *data.RuntimeDeps, source string) bool {
	if source == "" || source == orm.SeriesSourceDerived || deps == nil || deps.Storage == nil ||
		deps.Symbols == nil || deps.Exchange == nil || deps.Catalog == nil {
		return false
	}
	_, market, err := deps.ResolveIdentity()
	if err != nil || deps.Exchange.GetNetDisable() {
		return false
	}
	options := deps.KlineOptions()
	if options.NetDisable || (options.Backtest && options.NoDownload) {
		return false
	}
	if source == orm.SeriesSourceKline {
		return options.ClockValid && deps.Exchange.HasApi(banexg.ApiFetchOHLCV, market)
	}
	src := deps.Catalog.GetDataSource(source)
	if src == nil {
		return false
	}
	info := src.Info()
	if info == nil || seriesDownloadIntervalMS(info.TimeFrame) == 0 {
		return false
	}
	if ctrl, ok := src.(data.HistoryDownloadController); ok && !ctrl.AllowHistoryDownload() {
		return false
	}
	switch source {
	case orm.SeriesSourceFundingRate, orm.SeriesSourceOpenInterest, orm.SeriesSourceMarkKline,
		orm.SeriesSourceIndexKline, orm.SeriesSourcePremiumKline:
		return builtinSeriesDownloadAvailable(deps.Exchange, market, source)
	default:
		return true
	}
}

func builtinSeriesDownloadAvailable(exchange banexg.BanExchange, market, source string) bool {
	if market != banexg.MarketLinear && market != banexg.MarketInverse {
		return false
	}
	// The wrapper forwards optional methods even when its adapter lacks them.
	adapter := exchange
	for {
		wrapper, ok := adapter.(interface{ UnderlyingExchange() banexg.BanExchange })
		if !ok {
			break
		}
		adapter = wrapper.UnderlyingExchange()
	}
	switch source {
	case orm.SeriesSourceFundingRate:
		// The SDK's mandatory history method can be a stub. Its optional
		// archive interface gives us affirmative capability metadata.
		_, ok := adapter.(banexg.FundingRateArchiveFetcher)
		return ok
	case orm.SeriesSourceOpenInterest:
		_, ok := adapter.(banexg.DerivativesMetricsFetcher)
		return ok
	default:
		// Plain OHLCV support alone says nothing about alternate prices.
		_, ok := adapter.(banexg.PriceOHLCVArchiveFetcher)
		return ok && exchange.HasApi(banexg.ApiFetchOHLCV, market)
	}
}

func seriesDownloadIntervalMS(timeframe string) int64 {
	if len(timeframe) > 32 || validateMCPTF(timeframe) != nil {
		return 0
	}
	seconds, err := utils2.TFToSecSafe(timeframe)
	if err != nil || int64(seconds) > int64(seriesDownloadMaxSpan/time.Second) {
		return 0
	}
	return int64(seconds) * 1000
}

func (s *DevServer) handleDataSeriesDownload(c *fiber.Ctx) error {
	if !c.Is("json") {
		return fiber.NewError(fiber.StatusUnsupportedMediaType, "expected application/json")
	}
	body := c.BodyRaw()
	if len(body) > 4096 {
		return fiber.NewError(fiber.StatusRequestEntityTooLarge, "download request exceeds 4096 bytes")
	}
	var args seriesDownloadArgs
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&args); err != nil || decoder.Decode(new(any)) != io.EOF {
		return fiber.NewError(fiber.StatusBadRequest, "invalid download request")
	}
	task, err := s.submitSeriesDownload(c.UserContext(), args)
	if err != nil {
		var httpErr *fiber.Error
		if errors.As(err, &httpErr) {
			return httpErr
		}
		var toolErr *mcp.ToolError
		if errors.As(err, &toolErr) {
			switch {
			case toolErr.Stage == "conflict":
				return fiber.NewError(fiber.StatusConflict, toolErr.Reason)
			case toolErr.Stage == "lookup":
				return fiber.NewError(fiber.StatusNotFound, "original download task was removed")
			case toolErr.Stage == "submission" && toolErr.Reason == seriesDownloadBusy:
				return fiber.NewError(fiber.StatusConflict, seriesDownloadBusy)
			}
		}
		s.logger().Error("submit series download", zap.Error(err))
		return fiber.NewError(fiber.StatusInternalServerError, "could not start download")
	}
	return c.JSON(fiber.Map{"data": task})
}

func (s *DevServer) submitSeriesDownload(ctx context.Context, args seriesDownloadArgs) (any, error) {
	args.Source = strings.TrimSpace(args.Source)
	args.TimeFrame = strings.TrimSpace(args.TimeFrame)
	if len(args.Source) > 128 || args.Source == "" {
		return nil, fiber.NewError(fiber.StatusBadRequest, "expected a registered source")
	}
	if args.SID <= 0 {
		return nil, fiber.NewError(fiber.StatusBadRequest, "expected a positive sid")
	}
	if args.StartMS <= 0 || args.EndMS <= args.StartMS || args.EndMS > time.Now().UnixMilli() {
		return nil, fiber.NewError(fiber.StatusBadRequest, "expected a positive historical range")
	}
	if (args.Source == orm.SeriesSourceKline || orm.IsPriceKlineSource(args.Source) || args.Source == orm.SeriesSourceOpenInterest) &&
		args.StartMS < minAlignedBarTimeMS {
		return nil, fiber.NewError(fiber.StatusBadRequest, "expected Unix millisecond timestamps for bar alignment")
	}
	if strings.TrimSpace(args.Key) == "" || len(args.Key) > 128 {
		return nil, fiber.NewError(fiber.StatusBadRequest, "expected an idempotency_key of 1 to 128 bytes")
	}
	if len(args.TimeFrame) == 0 || len(args.TimeFrame) > 32 || args.TimeFrame == "event" {
		return nil, fiber.NewError(fiber.StatusBadRequest, "expected a supported bar timeframe")
	}
	if s.stopped.Load() {
		return nil, fiber.NewError(fiber.StatusServiceUnavailable, "dev server is stopping")
	}
	if s.Data == nil || s.Data.Symbols == nil {
		return nil, fiber.NewError(fiber.StatusBadRequest, "download is unavailable for this source")
	}
	// the sid names the instrument, the instrument its market: the download runs on that market's data venue
	symbol := s.Data.Symbols.BySID(args.SID)
	market := s.Data.Symbols.MarketOf(symbol)
	if symbol == nil || market == nil || symbol.Symbol == "" {
		return nil, fiber.NewError(fiber.StatusNotFound, "sid is unavailable in the markets of this runtime")
	}
	deps := s.Data.ForMarket(market)
	if !seriesDownloadAvailable(deps, args.Source) {
		return nil, fiber.NewError(fiber.StatusBadRequest, "download is unavailable for this source")
	}
	span := args.EndMS - args.StartMS
	if args.Source == orm.SeriesSourceKline {
		if err := validateKlineSeriesDownload(args.TimeFrame, span); err != nil {
			return nil, err
		}
	} else if !seriesDownloadSupportsTimeframe(deps.Catalog.GetDataSource(args.Source), args.TimeFrame) {
		return nil, fiber.NewError(fiber.StatusBadRequest, "timeframe is unavailable for this source")
	} else if interval := seriesDownloadIntervalMS(args.TimeFrame); interval == 0 || !seriesDownloadSpanAllowed(span, interval, interval) {
		return nil, fiber.NewError(fiber.StatusBadRequest, "unsupported timeframe or range exceeds download limits")
	}
	if args.Source == orm.SeriesSourceKline {
		canonical, err := deps.Symbols.ResolveExchange(deps.Exchange, symbol.Symbol)
		if err != nil || canonical == nil || canonical.ID != symbol.ID {
			return nil, fiber.NewError(fiber.StatusBadRequest, "sid cannot be resolved for K-line download")
		}
		return s.mcpDownload(ctx, mcpDownloadArgs{
			Key: args.Key, Market: market.Label, Pairs: []string{symbol.Symbol},
			Periods: []string{args.TimeFrame}, StartMS: args.StartMS, EndMS: args.EndMS,
		}, &mcp.Source{})
	}
	if !seriesDownloadSupportsSymbol(deps.Exchange, args.Source, symbol) {
		return nil, fiber.NewError(fiber.StatusBadRequest, "download is unavailable for this symbol")
	}
	sub := &orm.Subscription{Source: args.Source, TimeFrame: args.TimeFrame, Ins: symbol, Projection: orm.ProjectionAll}
	return s.submitCatalogSeriesDownload(ctx, deps, args, sub)
}

func validateKlineSeriesDownload(timeframe string, span int64) error {
	// Bound aliases before passing a request value to the SDK's global timeframe cache.
	badTF := fiber.NewError(fiber.StatusBadRequest, "unsupported K-line download timeframe")
	if len(timeframe) < 2 || len(timeframe) > 4 || timeframe[0] < '1' || timeframe[0] > '9' ||
		!strings.ContainsRune("mhdwMQy", rune(timeframe[len(timeframe)-1])) {
		return badTF
	}
	if _, err := strconv.Atoi(timeframe[:len(timeframe)-1]); err != nil {
		return badTF
	}
	interval := seriesDownloadIntervalMS(timeframe)
	if interval == 0 {
		return badTF
	}
	downTF, err := orm.GetDownTF(timeframe)
	if err != nil {
		return badTF
	}
	if !seriesDownloadSpanAllowed(span, interval, seriesDownloadIntervalMS(downTF)) {
		return fiber.NewError(fiber.StatusBadRequest, "range must cover at least one bar and at most 366 days and 100000 download bars")
	}
	return nil
}

func seriesDownloadSpanAllowed(span, interval, workInterval int64) bool {
	return span >= interval && span <= seriesDownloadMaxSpan.Milliseconds() && span <= seriesDownloadMaxBars*workInterval
}

func seriesDownloadSupportsTimeframe(src data.DataSource, timeframe string) bool {
	if src.Info().TimeFrame == timeframe {
		return true
	}
	multi, ok := src.(data.TimeFrameSeriesSource)
	if !ok {
		return false
	}
	info, ok := multi.SeriesInfoForTimeFrame(timeframe)
	return ok && info != nil && info.TimeFrame == timeframe && orm.ValidateSeriesInfo(info) == nil
}

func seriesDownloadSupportsSymbol(exchange banexg.BanExchange, source string, symbol *orm.Instrument) bool {
	switch source {
	case orm.SeriesSourceFundingRate, orm.SeriesSourceOpenInterest, orm.SeriesSourceMarkKline,
		orm.SeriesSourceIndexKline, orm.SeriesSourcePremiumKline:
		market, err := exchange.GetMarket(symbol.Symbol)
		if err != nil || market == nil || market.Inverse != symbol.Inverse || market.Future != (symbol.Kind == orm.KindFuture) || market.Spot || market.Option ||
			(!market.Swap && !market.Linear && !market.Inverse && !market.Contract) {
			return false
		}
		switch source {
		case orm.SeriesSourceFundingRate, orm.SeriesSourceOpenInterest, orm.SeriesSourcePremiumKline:
			return !market.Future
		}
	}
	return true
}

func (s *DevServer) submitCatalogSeriesDownload(ctx context.Context, deps *data.RuntimeDeps, args seriesDownloadArgs, sub *orm.Subscription) (any, error) {
	submission, err := newMCPSubmission(mcpDownloadMode, args.Key, args)
	if err != nil {
		return nil, err
	}
	_, conn, openErr := s.Conn()
	if openErr != nil {
		return nil, openErr
	}
	defer conn.Close()
	tx, err := submission.begin(ctx, conn.DB)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	task, err := submission.lookup(ctx, tx)
	if err != nil {
		return nil, err
	}
	if task != nil {
		return mcpTaskView(task), nil
	}
	switch s.claimMaintenance() {
	case fiber.StatusConflict:
		return nil, fiber.NewError(fiber.StatusConflict, seriesDownloadBusy)
	case fiber.StatusServiceUnavailable:
		return nil, fiber.NewError(fiber.StatusServiceUnavailable, "dev server is stopping")
	}
	started := false
	defer func() {
		if !started {
			s.dataTools.EndTask()
			s.wg.Done()
		}
	}()

	params, details := maintenanceTaskParams(&DataToolsArgs{
		Action: "download", Market: base.MarketLabel(deps.Symbols, sub.Ins), Exg: deps.Exchange,
		Pairs: []string{sub.Ins.Symbol}, Periods: []string{sub.TimeFrame},
		StartMs: args.StartMS, EndMs: args.EndMS,
	})
	details.Records = nil
	params.Info = details.encode()
	task, lease, err := s.insertMaintenanceTask(ctx, tx, params, func(id int64) error { return submission.finish(ctx, tx, id) })
	if err != nil {
		return nil, err
	}
	runCtx, cancel := context.WithTimeout(s.ctx, seriesDownloadTimeout)
	run := s.trackMaintenanceTask(task, details, cancel)
	go func() {
		defer s.wg.Done()
		defer s.dataTools.EndTask()
		defer lease.close()
		defer cancel()
		run.stage(MaintenanceDownloading)
		runErr := deps.Catalog.EnsureSeriesSubsRange(runCtx, orm.NewSeriesRepo(deps.Storage),
			[]*orm.Subscription{sub}, args.StartMS, args.EndMS)
		if runCtx.Err() == context.DeadlineExceeded {
			runErr = errs.NewMsg(errs.CodeTimeout, "series download timed out")
			run.finish(nil, runErr)
		} else {
			run.finish(runCtx.Err(), runErr)
		}
		if runErr != nil {
			s.logger().Error("series download failed", zap.Int64("task_id", task.ID), zap.Error(runErr))
		}
	}()
	started = true
	return mcpTaskView(task), nil
}
