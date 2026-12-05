package dev

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/base"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banexg/errs"
	"go.uber.org/zap"
)

type mcpSymbolsArgs struct {
	Exchange string `json:"exchange,omitempty"`
	Market   string `json:"market,omitempty"`
	Symbol   string `json:"symbol,omitempty"`
	Settle   string `json:"settle,omitempty"`
	AfterID  int32  `json:"after_id,omitempty"`
	Limit    int64  `json:"limit,omitempty"`
}

type mcpSeriesSchemaArgs struct {
	Source    string   `json:"source"`
	TimeFrame string   `json:"timeframe,omitempty"`
	Fields    []string `json:"fields,omitempty"`
}

type mcpSeriesArgs struct {
	mcpSeriesSchemaArgs
	SID     int32 `json:"sid"`
	StartMS int64 `json:"start_ms"`
	EndMS   int64 `json:"end_ms"`
	AfterMS int64 `json:"after_ms,omitempty"`
	Limit   int64 `json:"limit,omitempty"`
}

type mcpCoverageArgs struct {
	Source    string `json:"source,omitempty"`
	TimeFrame string `json:"timeframe,omitempty"`
	SID       int32  `json:"sid,omitempty"`
	Exchange  string `json:"exchange,omitempty"`
	Market    string `json:"market,omitempty"`
	Offset    int    `json:"offset,omitempty"`
	Limit     int64  `json:"limit,omitempty"`
}

type mcpDownloadArgs struct {
	Key      string   `json:"idempotency_key"`
	Exchange string   `json:"exchange"`
	Market   string   `json:"market"`
	Pairs    []string `json:"pairs"`
	Periods  []string `json:"periods"`
	StartMS  int64    `json:"start_ms"`
	EndMS    int64    `json:"end_ms"`
}

func (s *DevServer) registerMCPData(r *mcp.Registry) {
	mcp.Register(r, "list_symbols", "List symbols in SID order", mcp.Read,
		func(ctx context.Context, args mcpSymbolsArgs, source *mcp.Source) (any, error) {
			limit := int(pageLimit(args.Limit, 50, 200))
			result, err := s.listSymbols(ctx, &symbolListArgs{
				Exchange: args.Exchange, Market: args.Market, Symbol: args.Symbol, Settle: args.Settle,
				AfterID: args.AfterID, Limit: limit + 1,
			})
			if err != nil {
				return nil, err
			}
			rows := result["data"].([]*orm.ExSymbol)
			if len(rows) > limit {
				result["data"] = rows[:limit]
				source.NextCursor = rows[limit-1].ID
			}
			return result, nil
		})
	mcp.Register(r, "get_series_schema", "Read the registered series schema or physical K-line projection", mcp.Read,
		func(ctx context.Context, args mcpSeriesSchemaArgs, _ *mcp.Source) (any, error) {
			info, err := s.mcpSeriesInfo(args)
			if err != nil || info.Name != orm.SeriesSourceKline {
				return info, err
			}
			q, conn, openErr := dataConnFor(ctx, s.Data)
			if openErr != nil {
				return nil, openErr
			}
			defer conn.Release()
			schema, err := q.ReadKlineProjectionSchema(ctx, info.TimeFrame, args.Fields)
			if err != nil {
				return nil, mcpError("schema", "fields", boundedDiagnostic(err.Error()))
			}
			return schema, nil
		})
	mcp.Register(r, "query_series", "Read one page of raw DataSeries values, including custom fields and nulls", mcp.Read, s.mcpQuerySeries)
	mcp.Register(r, "get_data_coverage", "Read stored series coverage summaries for a venue, source, or symbol", mcp.Read,
		func(ctx context.Context, args mcpCoverageArgs, source *mcp.Source) (any, error) {
			if args.Offset < 0 {
				return nil, mcpError("validation", "offset", "expected a nonnegative offset")
			}
			limit := int(pageLimit(args.Limit, 50, 200))
			result, err := s.dataCoverage(ctx, &dataCoverageArgs{
				Source: args.Source, TimeFrame: args.TimeFrame, Sid: args.SID, Exchange: args.Exchange,
				Market: args.Market, Offset: args.Offset, Limit: limit,
			})
			if err != nil {
				return nil, err
			}
			rows := result["data"].([]*orm.SeriesRangeSummary)
			if len(rows) > 0 && int64(args.Offset)+int64(len(rows)) < result["total"].(int64) {
				source.NextCursor = args.Offset + len(rows)
			}
			return result, nil
		})
	mcp.Register(r, "submit_data_download", "Queue an idempotent K-line download and return its research task ID", mcp.Run, s.mcpDownload)
}

func (s *DevServer) mcpSeriesInfo(args mcpSeriesSchemaArgs) (*orm.SeriesInfo, error) {
	if s.Data == nil || s.Data.Catalog == nil {
		return nil, mcpError("schema", "source", "data runtime is unavailable")
	}
	for _, field := range args.Fields {
		if field == "" || strings.Contains(field, ",") {
			return nil, mcpError("validation", "fields", "use one nonempty name per field")
		}
	}
	info, err := base.SeriesSchema(s.Data, args.Source, args.TimeFrame, args.Fields)
	if err != nil {
		return nil, mcpError("schema", "source", boundedDiagnostic(err.Error()))
	}
	if info.Name == orm.SeriesSourceKline {
		if err := validateMCPTF(info.TimeFrame); err != nil {
			return nil, err
		}
	}
	return info, nil
}

func validateMCPTF(timeframe string) error {
	_, err := orm.NormalizeSubscription(orm.Subscription{
		Source: orm.SeriesSourceKline, TimeFrame: timeframe, ExSymbol: &orm.ExSymbol{ID: 1},
	})
	if err != nil {
		return mcpError("validation", "timeframe", boundedDiagnostic(err.Error()))
	}
	return nil
}

func (s *DevServer) mcpQuerySeries(ctx context.Context, args mcpSeriesArgs, source *mcp.Source) (any, error) {
	if args.SID <= 0 {
		return nil, mcpError("validation", "sid", "expected a positive symbol ID")
	}
	if args.StartMS <= 0 || args.EndMS <= args.StartMS {
		return nil, mcpError("validation", "start_ms", "expected a positive start before end_ms")
	}
	if args.AfterMS != 0 && (args.AfterMS < args.StartMS || args.AfterMS >= args.EndMS) {
		return nil, mcpError("validation", "after_ms", "cursor is outside the query window")
	}
	source.StartMS, source.EndMS = &args.StartMS, &args.EndMS
	info, err := s.mcpSeriesInfo(args.mcpSeriesSchemaArgs)
	if err != nil {
		return nil, err
	}
	limit := int(pageLimit(args.Limit, 100, 998))
	start := args.StartMS
	if args.AfterMS > 0 {
		start = args.AfterMS
	}
	result, err := base.QuerySeries(ctx, s.Data, base.SeriesArgs{
		Source: info.Name, TimeFrame: info.TimeFrame, SID: args.SID, Fields: strings.Join(args.Fields, ","),
		StartMS: start, EndMS: args.EndMS, Limit: limit + 2,
	})
	if err != nil {
		return nil, mcpError("query", "source", boundedDiagnostic(err.Error()))
	}
	// Keep a spare row for detecting the next page and allow for the inclusive
	// lower bound used by both readers.
	paginateMCPSeries(result, source, args.AfterMS, limit)
	return result, nil
}

func paginateMCPSeries(result *base.SeriesResult, source *mcp.Source, after int64, limit int) {
	rows := result.Data
	for len(rows) > 0 && rows[0].TimeMS <= after {
		rows = rows[1:]
	}
	if len(rows) > limit {
		rows = rows[:limit]
		source.NextCursor = rows[len(rows)-1].TimeMS
	}
	if rows == nil {
		rows = []*orm.DataSeries{}
	}
	result.Data = rows
}

const mcpDownloadMode = "data_download"

func (s *DevServer) mcpDownload(ctx context.Context, args mcpDownloadArgs, source *mcp.Source) (any, error) {
	if strings.TrimSpace(args.Exchange) == "" || strings.TrimSpace(args.Market) == "" {
		return nil, mcpError("validation", "exchange", "exchange and market are required")
	}
	if len(args.Pairs) < 1 || len(args.Pairs) > 100 || len(args.Periods) < 1 || len(args.Periods) > 10 {
		return nil, mcpError("validation", "pairs", "provide 1–100 pairs and 1–10 periods")
	}
	for _, pair := range args.Pairs {
		if strings.TrimSpace(pair) == "" {
			return nil, mcpError("validation", "pairs", "pair names cannot be empty")
		}
	}
	for _, period := range args.Periods {
		if err := validateMCPTF(period); err != nil {
			return nil, err
		}
	}
	if args.StartMS <= 0 || args.EndMS <= args.StartMS {
		return nil, mcpError("validation", "start_ms", "expected a positive start before end_ms")
	}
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
	if task == nil {
		dataArgs := &DataToolsArgs{Action: "download", Force: true, Exchange: args.Exchange, Market: args.Market,
			Pairs: args.Pairs, Periods: args.Periods, StartMs: args.StartMS, EndMs: args.EndMS}
		code, message, startErr := s.startDataTool(dataArgs, func() error {
			var addErr error
			task, addErr = ormu.New(tx).AddTask(ctx, ormu.AddTaskParams{
				Mode: mcpDownloadMode, Pairs: strings.Join(args.Pairs, ","), Periods: strings.Join(args.Periods, ","),
				CreateAt: btime.UTCStamp(), StartAt: args.StartMS, StopAt: args.EndMS, Status: ormu.BtStatusRunning,
			})
			if addErr != nil {
				return addErr
			}
			return submission.finish(ctx, tx, task.ID)
		}, func(runErr *errs.Error) { s.finishMCPDownload(task.ID, runErr) })
		if startErr != nil {
			return nil, mcpResearchTaskError(startErr, "submission", "download")
		}
		if code != http.StatusOK {
			if code == http.StatusConflict {
				return nil, &mcp.ToolError{Code: mcp.CodeInProgress, Stage: "submission", Field: "download", Reason: message, Retryable: true, RetryAfterMS: 1000}
			}
			return nil, mcpError("submission", "download", message)
		}
	}
	// A deduplicated lookup leaves its transaction open.
	_ = tx.Rollback()
	setMCPTaskSource(source, task)
	return s.mcpLoadTaskView(ctx, task)
}

func (s *DevServer) finishMCPDownload(id int64, runErr *errs.Error) {
	q, conn, err := s.Conn()
	if err != nil {
		s.logger().Error("open download task status", zap.Int64("task_id", id), zap.Error(err))
		return
	}
	defer conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	params := ormu.UpdateTaskParams{ID: id, Status: ormu.BtStatusDone, Progress: 1}
	if runErr != nil {
		params.Status, params.Progress = ormu.BtStatusFail, 0
		params.Info = fmt.Sprintf(`{"failure":%q}`, "download failed; see developer logs")
	}
	if err := q.UpdateTask(ctx, params); err != nil {
		s.logger().Error("update download task status", zap.Int64("task_id", id), zap.Error(err))
	}
}
