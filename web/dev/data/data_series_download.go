package data

import (
	"context"
	"database/sql"
	"errors"
	"github.com/banbox/banbot/web/workspace/devapi"
	"time"

	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/base"
	"github.com/banbox/banbot/web/dev/common"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
	wdata "github.com/banbox/banbot/web/workspace/data"
	"github.com/banbox/banbot/web/workspace/fail"
	"github.com/gofiber/fiber/v2"
	"go.uber.org/zap"
)

// SeriesDownloadBodyLimit bounds the JSON body of a series download request.
const SeriesDownloadBodyLimit = 4096

type seriesDownloadOut struct {
	Data any `json:"data"`
}

// seriesDownloadOp queues the download of one series range. It runs behind the diagnostics guard; the
// route is UI only (agents use submit_data_download for K-lines).
func (s *Handlers) seriesDownloadOp() op.Op {
	return devapi.Bind(s, op.Meta{Name: "start_data_series_download", Method: "POST", Path: "/data_series_download", Level: op.Edit, NoMCP: true,
		Summary: "Queue the download of one series range of one instrument as a task"},
		func(ctx context.Context, in wdata.DownloadArgs) (seriesDownloadOut, error) {
			task, err := s.submitSeriesDownload(ctx, in)
			if err != nil {
				return seriesDownloadOut{}, s.downloadFailure(err)
			}
			return seriesDownloadOut{Data: task}, nil
		})
}

// downloadFailure shows the page the failures it can act on and hides the rest behind a generic message.
func (s *Handlers) downloadFailure(err error) error {
	var dataErr *fail.Error
	if errors.As(err, &dataErr) {
		return devapi.WorkspaceError(err)
	}
	if out, ok := wdata.DownloadFailure(err); ok {
		return out
	}
	s.Logger().Error("submit series download", zap.Error(err))
	return fiber.NewError(fiber.StatusInternalServerError, "could not start download")
}

func (s *Handlers) submitSeriesDownload(ctx context.Context, args wdata.DownloadArgs) (any, error) {
	if s.Stopped.Load() {
		return nil, fiber.NewError(fiber.StatusServiceUnavailable, "dev server is stopping")
	}
	plan, err := wdata.PlanDownload(s.Data, args, time.Now().UnixMilli())
	if err != nil {
		return nil, err
	}
	if plan.Sub == nil {
		return s.mcpDownload(ctx, mcpDownloadArgs{
			Key: args.Key, Market: plan.Market, Pairs: []string{plan.Symbol.Symbol},
			Periods: []string{args.TimeFrame}, StartMS: args.StartMS, EndMS: args.EndMS,
		}, &mcp.Source{})
	}
	submission, tx, task, release, err := s.beginDownload(ctx, args.Key, args)
	if err != nil {
		return nil, err
	}
	defer release()
	if task == nil {
		task, err = wdata.StartCatalogDownload(ctx, s, plan.Deps, s.series, args, plan.Sub, base.MarketLabel(plan.Deps.Symbols, plan.Sub.Ins), tx,
			func(id int64) error { return submission.Finish(ctx, tx, id) })
		if err != nil {
			return nil, err
		}
	}
	return devapi.McpTaskView(task), nil
}

// beginDownload opens the idempotent submission of a download. The task of a replayed key is returned; else
// the open transaction to insert the new task in. release closes both.
func (s *Handlers) beginDownload(ctx context.Context, key string, payload any) (*devapi.McpSubmission, *sql.Tx, *ormu.Task, func(), error) {
	submission, err := devapi.NewMCPSubmission(common.McpDownloadMode, key, payload)
	if err != nil {
		return nil, nil, nil, nil, err
	}
	_, conn, connErr := s.Conn()
	if connErr != nil {
		return nil, nil, nil, nil, connErr
	}
	tx, err := submission.Begin(ctx, conn.DB)
	if err != nil {
		conn.Close()
		return nil, nil, nil, nil, err
	}
	release := func() { tx.Rollback(); conn.Close() }
	task, err := submission.Lookup(ctx, tx)
	if err != nil {
		release()
		return nil, nil, nil, nil, err
	}
	return submission, tx, task, release, nil
}
