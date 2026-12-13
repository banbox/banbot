package dev

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/orm/series"
	"github.com/banbox/banbot/web/base"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"

	wdata "github.com/banbox/banbot/web/workspace/data"
	"github.com/banbox/banbot/web/workspace/fail"
	"github.com/banbox/banexg/errs"
	"github.com/gofiber/fiber/v2"
	"go.uber.org/zap"
)

// seriesDownloadBodyLimit bounds the JSON body of a series download request.
const seriesDownloadBodyLimit = 4096

type seriesDownloadOut struct {
	Data any `json:"data"`
}

// seriesDownloadOp queues the download of one series range. It runs behind the diagnostics guard; the
// route is UI only (agents use submit_data_download for K-lines).
func (s *DevServer) seriesDownloadOp() op.Op {
	return bind(s, op.Meta{Name: "start_data_series_download", Method: "POST", Path: "/data_series_download", Level: op.Edit, NoMCP: true,
		Summary: "Queue the download of one series range of one instrument as a task"},
		func(ctx context.Context, in wdata.DownloadArgs) (seriesDownloadOut, error) {
			task, err := s.submitSeriesDownload(ctx, in)
			if err != nil {
				return seriesDownloadOut{}, s.downloadFailure(err)
			}
			return seriesDownloadOut{Data: task}, nil
		})
}

// limitBody rejects a request body above max bytes before the operation decodes it.
func limitBody(max int) fiber.Handler {
	return func(c *fiber.Ctx) error {
		if len(c.BodyRaw()) > max {
			return fiber.NewError(fiber.StatusRequestEntityTooLarge, "request body is too large")
		}
		return c.Next()
	}
}

// downloadFailure shows the page the failures it can act on and hides the rest behind a generic message.
func (s *DevServer) downloadFailure(err error) error {
	var httpErr *fiber.Error
	var dataErr *fail.Error
	var toolErr *mcp.ToolError
	switch {
	case errors.As(err, &httpErr):
		return httpErr
	case errors.As(err, &dataErr):
		return workspaceError(err)
	case errors.As(err, &toolErr) && toolErr.Stage == "conflict":
		return fiber.NewError(fiber.StatusConflict, toolErr.Reason)
	case errors.As(err, &toolErr) && toolErr.Stage == "lookup":
		return fiber.NewError(fiber.StatusNotFound, "original download task was removed")
	case errors.As(err, &toolErr) && toolErr.Stage == "submission" && toolErr.Reason == wdata.DownloadBusy:
		return fiber.NewError(fiber.StatusConflict, wdata.DownloadBusy)
	}
	s.logger().Error("submit series download", zap.Error(err))
	return fiber.NewError(fiber.StatusInternalServerError, "could not start download")
}

func (s *DevServer) submitSeriesDownload(ctx context.Context, args wdata.DownloadArgs) (any, error) {
	if s.stopped.Load() {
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
	return s.submitCatalogSeriesDownload(ctx, plan.Deps, args, plan.Sub)
}

func (s *DevServer) submitCatalogSeriesDownload(ctx context.Context, deps *data.RuntimeDeps, args wdata.DownloadArgs, sub *orm.Subscription) (any, error) {
	submission, tx, task, release, err := s.beginDownload(ctx, args.Key, args)
	if err != nil {
		return nil, err
	}
	defer release()
	if task != nil {
		return mcpTaskView(task), nil
	}
	switch s.claimMaintenance() {
	case fiber.StatusConflict:
		return nil, fiber.NewError(fiber.StatusConflict, wdata.DownloadBusy)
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
	params.Info = details.Encode()
	task, lease, err := s.insertMaintenanceTask(ctx, tx, params, func(id int64) error { return submission.finish(ctx, tx, id) })
	if err != nil {
		return nil, err
	}
	runCtx, cancel := context.WithTimeout(s.ctx, wdata.DownloadTimeout)
	run := s.trackMaintenanceTask(task, details, cancel)
	go func() {
		defer s.wg.Done()
		defer s.dataTools.EndTask()
		defer lease.Close()
		defer cancel()
		run.Stage(MaintenanceDownloading)
		runErr := deps.Catalog.EnsureSeriesSubsRange(runCtx, series.NewSeriesRepo(deps.Storage),
			[]*orm.Subscription{sub}, args.StartMS, args.EndMS)
		if runCtx.Err() == context.DeadlineExceeded {
			runErr = errs.NewMsg(errs.CodeTimeout, "series download timed out")
			run.Finish(nil, runErr)
		} else {
			run.Finish(runCtx.Err(), runErr)
		}
		if runErr != nil {
			s.logger().Error("series download failed", zap.Int64("task_id", task.ID), zap.Error(runErr))
		}
	}()
	started = true
	return mcpTaskView(task), nil
}

// beginDownload opens the idempotent submission of a download. The task of a replayed key is returned; else
// the open transaction to insert the new task in. release closes both.
func (s *DevServer) beginDownload(ctx context.Context, key string, payload any) (*mcpSubmission, *sql.Tx, *ormu.Task, func(), error) {
	submission, err := newMCPSubmission(mcpDownloadMode, key, payload)
	if err != nil {
		return nil, nil, nil, nil, err
	}
	_, conn, connErr := s.Conn()
	if connErr != nil {
		return nil, nil, nil, nil, connErr
	}
	tx, err := submission.begin(ctx, conn.DB)
	if err != nil {
		conn.Close()
		return nil, nil, nil, nil, err
	}
	release := func() { tx.Rollback(); conn.Close() }
	task, err := submission.lookup(ctx, tx)
	if err != nil {
		release()
		return nil, nil, nil, nil, err
	}
	return submission, tx, task, release, nil
}
