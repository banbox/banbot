package dev

import (
	"encoding/json"
	"fmt"
	"net/url"
	"strconv"
	"strings"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/derive"
	"github.com/banbox/banbot/factor"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/strat"
	"github.com/gofiber/fiber/v2"
)

const maxDerivedDiagnosticQuery = 16 * 1024

type derivedDiagnosticSpec struct {
	Name      string                `json:"name"`
	Timeframe string                `json:"timeframe"`
	Legs      map[string]derive.Leg `json:"legs"`
	Outputs   []derive.Output       `json:"outputs"`
	OHLC      bool                  `json:"ohlc"`
	Fill      string                `json:"fill"`
	MaxWaitMS int64                 `json:"max_wait_ms"`
}

type derivedDiagnosticLeg struct {
	Source   string   `json:"source"`
	Symbol   string   `json:"symbol"`
	Exchange string   `json:"exchange,omitempty"`
	Market   string   `json:"market,omitempty"`
	SID      int32    `json:"sid,omitempty"`
	Fields   []string `json:"fields"`
}

type derivedDiagnosticAlignment struct {
	Mode       string `json:"mode"`
	Fill       string `json:"fill"`
	MaxWaitMS  int64  `json:"max_wait_ms"`
	LiveWaitMS int64  `json:"live_wait_ms"`
	OHLC       bool   `json:"ohlc"`
}

type derivedDiagnosticWarmup struct {
	RequestedBars int `json:"requested_bars"`
	LookbackBars  int `json:"lookback_bars"`
	MaxWindowBars int `json:"max_window_bars"`
	SourceBars    int `json:"source_bars"`
}

type derivedDiagnosticResult struct {
	Status         string                      `json:"status"`
	InputModes     []string                    `json:"input_modes"`
	Limitation     string                      `json:"project_go_limitation"`
	Source         string                      `json:"source,omitempty"`
	Timeframe      string                      `json:"timeframe,omitempty"`
	DeclarationID  string                      `json:"declaration_id,omitempty"`
	DeclarationSID int32                       `json:"declaration_sid,omitempty"`
	StreamID       string                      `json:"stream_id,omitempty"`
	StreamSID      int32                       `json:"stream_sid,omitempty"`
	SourceLegs     []derivedDiagnosticLeg      `json:"source_legs,omitempty"`
	Alignment      *derivedDiagnosticAlignment `json:"alignment,omitempty"`
	Warmup         *derivedDiagnosticWarmup    `json:"warmup,omitempty"`
	BindingError   string                      `json:"binding_error,omitempty"`
}

func (s *DevServer) getDataDerivedDiagnostics(c *fiber.Ctx) error {
	c.Set(fiber.HeaderCacheControl, "no-store")
	rawQuery := c.Context().URI().QueryString()
	if len(rawQuery) > maxDerivedDiagnosticQuery {
		return c.Status(fiber.StatusRequestURITooLong).JSON(fiber.Map{"msg": "derived diagnostic query is too large"})
	}
	if len(c.BodyRaw()) != 0 {
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{"msg": "use query parameters for derived diagnostics"})
	}
	query, err := url.ParseQuery(string(rawQuery))
	if err != nil {
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{"msg": "invalid derived diagnostic query"})
	}
	result, err := s.previewDerivedDiagnostic(query)
	if err != nil {
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{"msg": err.Error()})
	}
	return c.JSON(fiber.Map{"data": result})
}

func (s *DevServer) previewDerivedDiagnostic(query url.Values) (*derivedDiagnosticResult, error) {
	result := &derivedDiagnosticResult{
		Status:     "capabilities",
		InputModes: []string{"expression", "spec"},
		Limitation: "Paste a declaration as an expression or JSON spec. Project Go declarations may depend on strategy callbacks and job context. The compiled project CLI internal inspect-data-plan can report their K-line requirements.",
	}
	if len(query) == 0 {
		return result, nil
	}
	for key, values := range query {
		switch key {
		case "expression", "timeframe", "warmup_bars", "spec", "job_symbol":
			if len(values) != 1 || strings.TrimSpace(values[0]) == "" {
				return nil, fmt.Errorf("%s must be supplied once with a value", key)
			}
		default:
			return nil, fmt.Errorf("unknown derived diagnostic parameter")
		}
	}
	var input *derivedDiagnosticSpec
	if raw := query.Get("spec"); raw != "" {
		if query.Has("expression") || query.Has("timeframe") {
			return nil, fmt.Errorf("spec is mutually exclusive with expression and timeframe")
		}
		decoder := json.NewDecoder(strings.NewReader(raw))
		decoder.DisallowUnknownFields()
		if !json.Valid([]byte(raw)) || decoder.Decode(&input) != nil || input == nil {
			return nil, fmt.Errorf("spec must be one JSON object with supported fields")
		}
	} else if !query.Has("expression") || !query.Has("timeframe") {
		return nil, fmt.Errorf("supply expression and timeframe, or spec")
	} else {
		input = &derivedDiagnosticSpec{Timeframe: query.Get("timeframe"), Outputs: []derive.Output{{Name: "value", Expr: query.Get("expression")}}}
	}
	warmup := 0
	if raw := query.Get("warmup_bars"); raw != "" {
		var err error
		warmup, err = strconv.Atoi(raw)
		if err != nil || warmup < 0 {
			return nil, fmt.Errorf("warmup_bars must be a non-negative integer")
		}
	}
	fill := derive.FillFFill
	switch input.Fill {
	case "", "ffill":
		input.Fill = "ffill"
	case "skip":
		fill = derive.FillSkip
	default:
		return nil, fmt.Errorf("fill must be ffill or skip")
	}
	spec := &derive.Spec{Name: input.Name, TimeFrame: strings.TrimSpace(input.Timeframe), Legs: input.Legs,
		Outputs: input.Outputs, OHLC: input.OHLC, Fill: fill, MaxWaitMS: input.MaxWaitMS}
	if _, ok := factor.ParseTimeFrameMS(spec.TimeFrame); !ok {
		return nil, fmt.Errorf("timeframe must be a positive numeric bar interval, such as 15m or 1h")
	}
	program, err := derive.Compile(spec)
	if err != nil {
		return nil, err
	}
	extraWarmup := program.Lookback() + 2
	if warmup > int(^uint(0)>>1)-extraWarmup {
		return nil, fmt.Errorf("warmup_bars exceeds the supported range")
	}
	result.Status = "compiled"
	result.Source, result.Timeframe = orm.SeriesSourceDerived, spec.TimeFrame
	result.DeclarationID, result.DeclarationSID = program.Identity(spec, nil)
	result.Alignment = &derivedDiagnosticAlignment{Mode: "closed_bar_timestamp", Fill: input.Fill,
		MaxWaitMS: spec.MaxWaitMS, LiveWaitMS: spec.MaxWaitMS, OHLC: spec.OHLC}
	if result.Alignment.LiveWaitMS == 0 {
		result.Alignment.LiveWaitMS = core.DelayBatchMS
	}
	result.Warmup = &derivedDiagnosticWarmup{RequestedBars: warmup, LookbackBars: program.Lookback(),
		MaxWindowBars: program.MaxWindow(), SourceBars: warmup + extraWarmup}
	for i := 0; i < program.NumLegs(); i++ {
		leg := program.Leg(i)
		result.SourceLegs = append(result.SourceLegs, derivedDiagnosticLeg{Source: orm.SeriesSourceKline,
			Symbol: leg.Symbol, Exchange: leg.Exchange, Market: leg.Market,
			Fields: orm.MergeSeriesFields(orm.DefaultKlineFields(), program.Fields(i))})
	}
	s.bindDerivedDiagnostic(result, spec, program, warmup, strings.TrimSpace(query.Get("job_symbol")))
	return result, nil
}

func (s *DevServer) bindDerivedDiagnostic(result *derivedDiagnosticResult, spec *derive.Spec, program *derive.Program, warmup int, symbol string) {
	exchange, market, err := s.identity()
	if err != nil || s.symbols() == nil {
		result.BindingError = "current runtime symbol catalog is unavailable"
		return
	}
	jobSymbol := &orm.ExSymbol{Exchange: exchange, Market: market}
	if symbol != "" {
		jobSymbol = s.symbols().GetExSymbol2(exchange, market, symbol)
		if jobSymbol == nil || jobSymbol.ID <= 0 {
			result.BindingError = "job_symbol is outside the current exchange and market catalog"
			return
		}
	}
	state := strat.NewStateWithRuntime(nil, nil, s.Data.Config.View(), s.symbols(), s.Data.Exchange)
	// A non-nil inspection effect hook disables symbol creation and loading on cache misses.
	job := strat.NewInspectionJob(nil, nil, jobSymbol, spec.TimeFrame, "", func(string) {})
	job.BindRuntimeState(state, nil, nil)
	// Leg resolution is timeframe independent. Expansion validates subscriptions
	// through a global timeframe cache, so use a fixed interval for catalog binding.
	bindingSpec := *spec
	bindingSpec.TimeFrame = "1m"
	sub := strat.NewDeriveSub(&bindingSpec)
	sub.WarmupNum = warmup
	_, legs, err := job.ExpandDerivedSub(sub)
	if err != nil {
		result.BindingError = err.Error()
		return
	}
	resolved := make([]derive.Leg, len(legs))
	for i, leg := range legs {
		item := leg.ExSymbol
		resolved[i] = derive.Leg{Symbol: item.Symbol, Exchange: item.Exchange, Market: item.Market}
		result.SourceLegs[i] = derivedDiagnosticLeg{Source: leg.Source, Symbol: item.Symbol, Exchange: item.Exchange,
			Market: item.Market, SID: item.ID, Fields: leg.Fields}
	}
	result.Status = "bound"
	result.StreamID, result.StreamSID = program.Identity(spec, resolved)
}
