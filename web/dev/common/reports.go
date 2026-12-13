package common

import (
	"context"
	"errors"
	"net/http"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/base"
	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banbot/web/workspace/report"
	"github.com/gofiber/fiber/v2"
)

// reports is the report reader of this server, built on first use over the task database and the
// backtest directory.
func (s *Core) Reports() *report.Service {
	s.ReportOnce.Do(func() {
		s.ReportSvc = report.NewService(report.Deps{
			Layout: func() report.Layout {
				return report.Layout{BacktestDir: s.BacktestDir(), DataDir: s.DataDir()}
			},
			Task: func(ctx context.Context, id int64) (*ormu.Task, error) {
				qu, conn, err := s.Conn()
				if err != nil {
					return nil, err
				}
				defer conn.Close()
				return qu.GetTask(ctx, id)
			},
			FindTasks: func(ctx context.Context, params ormu.FindTasksParams) ([]*ormu.Task, error) {
				qu, conn, err := s.Conn()
				if err != nil {
					return nil, err
				}
				defer conn.Close()
				rows, findErr := qu.FindTasks(ctx, params)
				if findErr != nil {
					return nil, findErr
				}
				return rows, nil
			},
			DataSource: ConfigDataSource,
			SymbolViews: func(cfg *config.Config) map[string]*base.SymbolView {
				symbols := s.Symbols()
				if symbols == nil {
					return nil
				}
				return base.SymbolViewMap(symbols, s.MarketSymbols(cfg.MarketLabels()...))
			},
		})
	})
	return s.ReportSvc
}

// reportErr maps the errors of the report readers to the transport errors of the web API.
func ReportErr(err error) error {
	var arg *report.ArgError
	switch {
	case err == nil:
		return nil
	case errors.As(err, &arg):
		return op.Invalid(arg.Field, arg.Message)
	case errors.Is(err, report.ErrNotFound):
		return fiber.NewError(http.StatusNotFound, err.Error())
	case errors.Is(err, report.ErrCancelled):
		return fiber.NewError(http.StatusConflict, err.Error())
	case errors.Is(err, report.ErrUnavailable):
		return fiber.NewError(http.StatusServiceUnavailable, err.Error())
	case errors.Is(err, report.ErrConflict):
		return fiber.NewError(http.StatusConflict, err.Error())
	case errors.Is(err, report.ErrUnprocessable):
		return fiber.NewError(http.StatusUnprocessableEntity, err.Error())
	case errors.Is(err, report.ErrNotText):
		return fiber.NewError(http.StatusBadRequest, err.Error())
	}
	return err
}
