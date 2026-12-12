package dev

import wresearch "github.com/banbox/banbot/web/workspace/research"

type (
	StrategyInspection  = wresearch.StrategyInspection
	ResolvedValue       = wresearch.ResolvedValue
	PreflightIssue      = wresearch.PreflightIssue
	BacktestInspection  = wresearch.Inspection
	strategyCatalogData = wresearch.StrategyCatalog
)

func strategyCatalog() strategyCatalogData { return wresearch.Catalog() }
