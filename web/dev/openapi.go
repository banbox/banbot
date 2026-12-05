package dev

import (
	"github.com/banbox/banbot/web/openapi"
	"github.com/gofiber/fiber/v2"
)

func devOpenAPI(basicAuth bool) fiber.Handler {
	var schemes openapi.Schemes
	authErrors := map[string]string{}
	if basicAuth {
		schemes = openapi.Schemes{"basicAuth": {"type": "http", "scheme": "basic"}}
		authErrors["401"] = "Missing or invalid Basic Auth credentials"
	}
	rangeErrors := map[string]string{
		"400": "Invalid query parameters",
		"500": "Series range lookup failed",
	}
	for status, description := range authErrors {
		rangeErrors[status] = description
	}
	paths := map[string]any{
		"/api/dev/strategy_catalog": openapi.GET("getStrategyCatalog", "List strategy definitions and backtest modes", strategyCatalogSchema(), nil, authErrors),
		"/api/dev/series_ranges": openapi.GET("listSeriesRanges", "List stored time-series coverage", seriesRangesSchema(), []map[string]any{
			seriesRangeQuery("source", "Series source. Use kline for all K-line tables.", openapi.Schema{"type": "string"}),
			seriesRangeQuery("table", "Exact storage table name.", openapi.Schema{"type": "string"}),
			seriesRangeQuery("tf", "Timeframe.", openapi.Schema{"type": "string"}),
			seriesRangeQuery("sid", "Symbol ID. A positive ID selects one symbol.", openapi.Schema{"type": "integer", "format": "int32"}),
			seriesRangeQuery("has_data", "Use all or omit for either state. Use true or 1 for data and false or 0 for gaps.", openapi.Schema{"type": "string"}),
			seriesRangeQuery("offset", "Number of rows to skip.", openapi.Schema{"type": "integer", "default": 0}),
			seriesRangeQuery("limit", "Page size. Omitted values and values outside 1 to 500 use 100.", openapi.Schema{"type": "integer", "default": 100}),
			seriesRangeQuery("exchange", "Exchange. Omit to use the server runtime.", openapi.Schema{"type": "string"}),
			seriesRangeQuery("market", "Market. Omit to use the server runtime.", openapi.Schema{"type": "string"}),
		}, rangeErrors),
	}
	doc := openapi.Document("BanBot Developer Read API", "1.0.0", paths, schemes)
	return func(c *fiber.Ctx) error { return c.JSON(doc) }
}

func seriesRangeQuery(name, description string, schema openapi.Schema) map[string]any {
	return map[string]any{"in": "query", "name": name, "description": description, "schema": schema}
}

func strategyCatalogSchema() openapi.Schema {
	str := openapi.Schema{"type": "string"}
	strs := openapi.Array(str)
	flag := openapi.Schema{"type": "boolean"}
	param := openapi.Object(map[string]openapi.Schema{
		"name": str, "type": str, "path": str, "fallback_path": str,
		"default": {"description": "Scalar YAML default for the declared parameter type."},
		"minimum": {"type": "number"}, "maximum": {"type": "number"},
		"description": str, "choices": strs,
	}, "name", "type", "path", "description")
	input := openapi.Object(map[string]openapi.Schema{
		"source": str, "timeframe": str, "fields": {"type": "array", "items": str, "nullable": true},
	}, "source", "fields")
	factor := openapi.Object(map[string]openapi.Schema{
		"id": str, "name": str, "version": str,
		"parameters": openapi.Array(param), "data_requirements": openapi.Array(input),
	}, "id", "name")
	return openapi.Object(map[string]openapi.Schema{
		"data": openapi.Object(map[string]openapi.Schema{
			"version": {"type": "integer"}, "engines": strs,
			"definitions": {"type": "array", "items": str, "nullable": true}, "portfolio_builders": strs,
			"factor_strategies": openapi.Array(factor),
			"backtest_modes":    strs, "mixed_mode": str,
			"research_tasks": flag, "live_binding_required": flag,
		}, "version", "engines", "definitions", "portfolio_builders", "factor_strategies", "backtest_modes", "mixed_mode", "research_tasks", "live_binding_required"),
	}, "data")
}

func seriesRangesSchema() openapi.Schema {
	str := openapi.Schema{"type": "string"}
	int32 := openapi.Schema{"type": "integer", "format": "int32"}
	int64 := openapi.Schema{"type": "integer", "format": "int64"}
	flag := openapi.Schema{"type": "boolean"}
	symbol := openapi.Object(map[string]openapi.Schema{
		"id": int32, "exchange": str, "exg_real": str, "market": str, "symbol": str,
		"combined": flag, "list_ms": int64, "delist_ms": int64, "agg_rules": str,
	}, "id", "exchange", "exg_real", "market", "symbol", "combined", "list_ms", "delist_ms", "agg_rules")
	row := openapi.Object(map[string]openapi.Schema{
		"sid": int32, "table": str, "source": str, "timeframe": str,
		"start_ms": int64, "stop_ms": int64, "has_data": flag, "segments": int64, "symbol": symbol,
	}, "sid", "table", "source", "timeframe", "start_ms", "stop_ms", "has_data", "segments")
	return openapi.Object(map[string]openapi.Schema{
		"data": {"type": "array", "items": row, "nullable": true}, "total": int64,
	}, "data", "total")
}
