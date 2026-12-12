package dev

import (
	"context"
	"errors"
	"fmt"
	wresearch "github.com/banbox/banbot/web/workspace/research"
	"mime"
	"net"
	"net/url"
	"slices"
	"strings"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/opt"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/workspace/deploy"
	"github.com/banbox/banbot/web/workspace/report"
	"github.com/gofiber/fiber/v2"
)

// deployDeps connects the paper deployment service to this server's data directory, the paper check of the
// binary that embeds the server and the research sources of the dev workspace.
func (s *DevServer) initDeployment(base *config.RunSpec, inspect func(context.Context, *config.RunSpec, string) []deploy.Check) {
	s.deployment.Base, s.deployment.Inspect = base, inspect
	s.deployment.DataDir, s.deployment.StrategyDir = s.DataDir, s.StrategyDir
	s.deployment.Research = s.deployResearchInput
}

func inPrivateDeployDir(path, dataDir string) bool {
	return deployPathConflict(path, dataDir, false)
}

func isDeployLoopback(host string) bool {
	host = strings.Trim(host, "[]")
	return strings.EqualFold(host, "localhost") || net.ParseIP(host).IsLoopback()
}

func (s *DevServer) guardDeploy(c *fiber.Ctx) error {
	c.Set(fiber.HeaderCacheControl, "no-store")
	if !s.deployment.Ready() {
		return fiber.NewError(fiber.StatusForbidden, "deploy_local_auth_required")
	}
	host := string(c.Context().Host())
	hostname, _, err := net.SplitHostPort(host)
	if err != nil {
		hostname = host
	}
	if !isDeployLoopback(hostname) || !c.Context().RemoteIP().IsLoopback() {
		return fiber.ErrForbidden
	}
	if origin := c.Get(fiber.HeaderOrigin); origin != "" {
		u, err := url.Parse(origin)
		if err != nil || u.Scheme != c.Protocol() || !strings.EqualFold(u.Host, host) {
			return fiber.ErrForbidden
		}
	}
	if c.Method() == fiber.MethodPost {
		media, _, _ := mime.ParseMediaType(c.Get(fiber.HeaderContentType))
		if media != fiber.MIMEApplicationJSON || len(c.Body()) > 4096 {
			return fiber.ErrBadRequest
		}
	}
	return c.Next()
}

// fiberToolError maps the *fiber.Error a core function returns to the tool error of its status;
// other errors pass through for the registry to classify.
func fiberToolError(err error) error {
	var fe *fiber.Error
	if errors.As(err, &fe) {
		te := statusToolError(fe.Code, fe.Message)
		te.Status = fe.Code // REST keeps the status the core chose
		return te
	}
	return err
}

// deployResearchInput loads the research configuration of a completed backtest or a successful optimization
// trial; deploy.Paper calls it for the non-strategy sources.
func (s *DevServer) deployResearchInput(ctx context.Context, request deploy.Request) (*config.UnifiedConfig, error) {
	var raw string
	switch request.Source {
	case "backtest":
		q, conn, err := s.Conn()
		if err != nil {
			return nil, err
		}
		task, readErr := getBacktestTask(ctx, q, request.TaskID)
		conn.Close()
		if readErr != nil || task.Status != ormu.BtStatusDone {
			return nil, fmt.Errorf("backtest is unavailable")
		}
		raw, readErr = s.backtestSnapshot(task)
		if readErr != nil {
			return nil, readErr
		}
	case "trial":
		if !optimizeTrialValid(request.Trial) {
			return nil, fmt.Errorf("invalid trial id")
		}
		task, err := s.getOptimizeTask(ctx, request.TaskID)
		if err != nil {
			return nil, err
		}
		results, err := s.getOptimizeTrials(ctx, task.ID, true)
		if err != nil {
			return nil, err
		}
		index := slices.IndexFunc(results.Trials, func(trial opt.WorkbenchTrial) bool { return trial.ID == request.Trial })
		if index < 0 || results.Trials[index].Status != "ok" {
			return nil, fmt.Errorf("successful trial is unavailable")
		}
		input, err := s.optimizeSnapshot(task)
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
