package common

import (
	wresearch "github.com/banbox/banbot/web/workspace/research"
)

type (
	StrategyInspection  = wresearch.StrategyInspection
	ResolvedValue       = wresearch.ResolvedValue
	PreflightIssue      = wresearch.PreflightIssue
	BacktestInspection  = wresearch.Inspection
	StrategyCatalogData = wresearch.StrategyCatalog
)

func StrategyCatalog() StrategyCatalogData { return wresearch.Catalog() }
