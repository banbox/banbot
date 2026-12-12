package dev

import (
	"github.com/banbox/banbot/config"
	wresearch "github.com/banbox/banbot/web/workspace/research"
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
	DataCoverage    []wresearch.Coverage          `json:"data_coverage,omitempty"`
	Strategies      []StrategyInspection          `json:"strategies"`
	Warnings        []PreflightIssue              `json:"warnings"`
	Origins         map[string]config.FieldOrigin `json:"origins"`
	EffectiveConfig string                        `json:"effective_config"`
}
