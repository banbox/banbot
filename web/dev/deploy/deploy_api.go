package deploy

import (
	"context"
	"fmt"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/opt"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/dev/backtest"
	"github.com/banbox/banbot/web/dev/common"
	"github.com/banbox/banbot/web/workspace/deploy"
	"github.com/banbox/banbot/web/workspace/report"
	wresearch "github.com/banbox/banbot/web/workspace/research"
	"github.com/gofiber/fiber/v2"
	"slices"
)

// deployDeps connects the paper deployment service to this server's data directory, the paper check of the
// binary that embeds the server and the research sources of the dev workspace.
func (s *Handlers) initDeployment(base *config.RunSpec, inspect func(context.Context, *config.RunSpec, string) []deploy.Check) {
	s.deployment.Base, s.deployment.Inspect = base, inspect
	s.deployment.DataDir, s.deployment.StrategyDir = s.DataDir, s.StrategyDir
	s.deployment.Research = s.deployResearchInput
}

func (s *Handlers) guardDeploy(c *fiber.Ctx) error {
	c.Set(fiber.HeaderCacheControl, "no-store")
	if !s.deployment.Ready() {
		return fiber.NewError(fiber.StatusForbidden, "deploy_local_auth_required")
	}
	switch (deploy.LocalRequest{Host: string(c.Context().Host()), RemoteLocal: c.Context().RemoteIP().IsLoopback(),
		Origin: c.Get(fiber.HeaderOrigin), Scheme: c.Protocol(), Post: c.Method() == fiber.MethodPost,
		ContentType: c.Get(fiber.HeaderContentType), BodyLen: len(c.Body())}).Allow() {
	case fiber.StatusForbidden:
		return fiber.ErrForbidden
	case fiber.StatusBadRequest:
		return fiber.ErrBadRequest
	}
	return c.Next()
}

// deployResearchInput loads the research configuration of a completed backtest or a successful optimization
// trial; deploy.Paper calls it for the non-strategy sources.
func (s *Handlers) deployResearchInput(ctx context.Context, request deploy.Request) (*config.UnifiedConfig, error) {
	var raw string
	switch request.Source {
	case "backtest":
		q, conn, err := s.Conn()
		if err != nil {
			return nil, err
		}
		task, readErr := backtest.GetBacktestTask(ctx, q, request.TaskID)
		conn.Close()
		if readErr != nil || task.Status != ormu.BtStatusDone {
			return nil, fmt.Errorf("backtest is unavailable")
		}
		raw, readErr = s.bt.BacktestSnapshot(task)
		if readErr != nil {
			return nil, readErr
		}
	case "trial":
		if !common.OptimizeTrialValid(request.Trial) {
			return nil, fmt.Errorf("invalid trial id")
		}
		task, err := s.research.GetOptimizeTask(ctx, request.TaskID)
		if err != nil {
			return nil, err
		}
		results, err := s.research.OptimizeTrials(ctx, task.ID, true)
		if err != nil {
			return nil, err
		}
		index := slices.IndexFunc(results.Trials, func(trial opt.WorkbenchTrial) bool { return trial.ID == request.Trial })
		if index < 0 || results.Trials[index].Status != "ok" {
			return nil, fmt.Errorf("successful trial is unavailable")
		}
		input, err := s.research.OptimizeSnapshot(task)
		if err != nil {
			return nil, err
		}
		draft, err := wresearch.TrialDraft(input, results.Trials[index])
		if err != nil {
			return nil, err
		}
		raw = string(draft)
	default:
		return nil, fmt.Errorf("invalid research source")
	}
	if len(raw) == 0 || len(raw) > report.SnapshotLimit {
		return nil, fmt.Errorf("invalid source snapshot size")
	}
	spec, err := config.LoadRunSpec(&config.CmdArgs{NoDefault: true, ConfigData: raw, DataDir: s.DataDir()}, false)
	if err != nil {
		return nil, err
	}
	return spec.Config(), nil
}
