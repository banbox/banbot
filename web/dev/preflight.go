package dev

import (
	"encoding/json"
	"slices"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/factor/runner"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/base"
	"github.com/gofiber/fiber/v2"
)

type StrategyInspection struct {
	Engine    string                   `json:"engine"`
	Name      string                   `json:"name"`
	ID        string                   `json:"id"`
	Account   string                   `json:"account"`
	TimeFrame string                   `json:"timeframe,omitempty"`
	Resolved  map[string]ResolvedValue `json:"resolved,omitempty"`
}

type ResolvedValue struct {
	Value  any                `json:"value"`
	Origin config.FieldOrigin `json:"origin"`
}

type PreflightIssue struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// DataChecked reports whether the explicit time-series coverage checks completed.
type BacktestInspection struct {
	Version         int                           `json:"version"`
	Engines         []string                      `json:"engines"`
	ExecutionMode   string                        `json:"execution_mode"`
	DataChecked     bool                          `json:"data_checked"`
	DataCoverage    []backtestCoverage            `json:"data_coverage,omitempty"`
	Strategies      []StrategyInspection          `json:"strategies"`
	Warnings        []PreflightIssue              `json:"warnings"`
	Origins         map[string]config.FieldOrigin `json:"origins"`
	EffectiveConfig string                        `json:"effective_config"`
}

func getStrategyCatalog(c *fiber.Ctx) error {
	return c.JSON(fiber.Map{"data": strategyCatalog()})
}

func (s *DevServer) handleBacktestPreflight(c *fiber.Ctx) error {
	args := new(preflightArgs)
	if err := base.VerifyArg(c, args, base.ArgBody); err != nil {
		return err
	}
	inspection, err := s.backtestPreflightInspection(c.UserContext(), args)
	if err == errPreflightUnavailable {
		return c.Status(fiber.StatusServiceUnavailable).JSON(fiber.Map{"msg": err.Error(), "errors": []PreflightIssue{{"unavailable", err.Error()}}})
	}
	if err != nil {
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{"msg": err.Error(), "errors": []PreflightIssue{{"invalid_config", err.Error()}}})
	}
	return c.JSON(fiber.Map{"data": inspection})
}

// Projection only: parse task YAML without loading files, defaults or resources.
func appendBacktestMetadata(task *ormu.Task, values map[string]any) {
	// ToMap merges structured Info but older scheduler failures are plain text.
	if task.Info != "" && !json.Valid([]byte(task.Info)) {
		values["info"] = task.Info
	}
	u, err := config.ParseUnifiedYAML([]byte(task.Config), "task")
	if err != nil {
		return
	}
	var engines []string
	for _, policy := range u.RunPolicy {
		engines = append(engines, policy.Engine)
	}
	slices.Sort(engines)
	values["engines"] = slices.Compact(engines)
	if slices.Contains(engines, config.EngineFactor) {
		mode, _ := u.Execution["mode"].(string)
		if mode == "" {
			mode = string(runner.Events)
		}
		values["executionMode"] = mode
	}
}
