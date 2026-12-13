package data

import (
	"encoding/json"
	"fmt"
	"net/url"
	"strconv"
	"strings"

	fcore "github.com/banbox/banbot/factor/core"
	"github.com/banbox/banbot/strat/engine"
	"github.com/banbox/banbot/web/workspace/fail"

	"github.com/banbox/banbot/core"
	bdata "github.com/banbox/banbot/data"
	"github.com/banbox/banbot/derive"
	exgmarket "github.com/banbox/banbot/exg/market"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banbot/web/base"
)

// MaxDerivedQuery bounds the encoded query of a derived preview.
const MaxDerivedQuery = 16 * 1024

type derivedSpec struct {
	Name      string                `json:"name"`
	Timeframe string                `json:"timeframe"`
	Legs      map[string]derive.Leg `json:"legs"`
	Outputs   []derive.Output       `json:"outputs"`
	OHLC      bool                  `json:"ohlc"`
	Fill      string                `json:"fill"`
	MaxWaitMS int64                 `json:"max_wait_ms"`
}

type DerivedLeg struct {
	Source   string   `json:"source"`
	Symbol   string   `json:"symbol"`
	Exchange string   `json:"exchange,omitempty"`
	Market   string   `json:"market,omitempty"`
	SID      int32    `json:"sid,omitempty"`
	Fields   []string `json:"fields"`
}

type DerivedAlignment struct {
	Mode       string `json:"mode"`
	Fill       string `json:"fill"`
	MaxWaitMS  int64  `json:"max_wait_ms"`
	LiveWaitMS int64  `json:"live_wait_ms"`
	OHLC       bool   `json:"ohlc"`
}

type DerivedWarmup struct {
	RequestedBars int `json:"requested_bars"`
	LookbackBars  int `json:"lookback_bars"`
	MaxWindowBars int `json:"max_window_bars"`
	SourceBars    int `json:"source_bars"`
}

type DerivedResult struct {
	Status         string            `json:"status"`
	InputModes     []string          `json:"input_modes"`
	Limitation     string            `json:"project_go_limitation"`
	Source         string            `json:"source,omitempty"`
	Timeframe      string            `json:"timeframe,omitempty"`
	DeclarationID  string            `json:"declaration_id,omitempty"`
	DeclarationSID int32             `json:"declaration_sid,omitempty"`
	StreamID       string            `json:"stream_id,omitempty"`
	StreamSID      int32             `json:"stream_sid,omitempty"`
	SourceLegs     []DerivedLeg      `json:"source_legs,omitempty"`
	Alignment      *DerivedAlignment `json:"alignment,omitempty"`
	Warmup         *DerivedWarmup    `json:"warmup,omitempty"`
	BindingError   string            `json:"binding_error,omitempty"`
}

// PreviewDerived compiles the derived-series declaration in query and binds it to the runtime catalog.
// An empty query returns the capabilities of the preview.
func PreviewDerived(deps *bdata.RuntimeDeps, query url.Values) (*DerivedResult, error) {
	result := &DerivedResult{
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
	var input *derivedSpec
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
		input = &derivedSpec{Timeframe: query.Get("timeframe"), Outputs: []derive.Output{{Name: "value", Expr: query.Get("expression")}}}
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
	if _, ok := fcore.ParseTimeFrameMS(spec.TimeFrame); !ok {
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
	result.Alignment = &DerivedAlignment{Mode: "closed_bar_timestamp", Fill: input.Fill,
		MaxWaitMS: spec.MaxWaitMS, LiveWaitMS: spec.MaxWaitMS, OHLC: spec.OHLC}
	if result.Alignment.LiveWaitMS == 0 {
		result.Alignment.LiveWaitMS = core.DelayBatchMS
	}
	result.Warmup = &DerivedWarmup{RequestedBars: warmup, LookbackBars: program.Lookback(),
		MaxWindowBars: program.MaxWindow(), SourceBars: warmup + extraWarmup}
	for i := 0; i < program.NumLegs(); i++ {
		leg := program.Leg(i)
		result.SourceLegs = append(result.SourceLegs, DerivedLeg{Source: orm.SeriesSourceKline,
			Symbol: leg.Symbol, Exchange: leg.Exchange, Market: leg.Market,
			Fields: orm.MergeSeriesFields(orm.DefaultKlineFields(), program.Fields(i))})
	}
	bindDerived(deps, result, spec, program, warmup, strings.TrimSpace(query.Get("job_symbol")), strings.TrimSpace(query.Get("market")))
	return result, nil
}

// bindDerivedDiagnostic resolves the legs against the runtime catalog. The job is bound to job_symbol (its market
// follows from the instrument) or, without one, to the data venue of the market named by label; a runtime with
// several markets needs one of the two.
func bindDerived(deps *bdata.RuntimeDeps, result *DerivedResult, spec *derive.Spec, program *derive.Program, warmup int, symbol, label string) {
	symbols, markets := deps.Symbols, Markets(deps)
	if symbols == nil || markets.Len() == 0 {
		result.BindingError = "current runtime symbol catalog is unavailable"
		return
	}
	var jobSymbol *orm.Instrument
	if symbol != "" {
		ins, resolveErr := base.ResolveInstrument(symbols, base.InstrumentRef{Market: label, Symbol: symbol})
		if resolveErr != nil || ins == nil || ins.ID <= 0 || symbols.MarketOf(ins) == nil {
			result.BindingError = "job_symbol is outside the markets of this runtime"
			return
		}
		jobSymbol = ins
	} else {
		// Without a job symbol the job is bound to the venue only.
		market, marketErr := markets.Pick("derived source binding without job_symbol", label, "the market parameter")
		if marketErr != nil {
			result.BindingError = marketErr.Message()
			return
		}
		jobSymbol = &orm.Instrument{Scope: market.DataVenueID()}
	}
	state := engine.NewStateWithEnv(&rtenv.Env{Config: deps.Config, Symbols: symbols, Markets: markets})
	// A non-nil inspection effect hook disables symbol creation and loading on cache misses.
	job := strat.NewInspectionJob(nil, nil, jobSymbol, spec.TimeFrame, "", func(string) {})
	engine.Of(job).BindRuntimeState(state, nil, nil)
	// Leg resolution is timeframe independent. Expansion validates subscriptions
	// through a global timeframe cache, so use a fixed interval for catalog binding.
	bindingSpec := *spec
	bindingSpec.TimeFrame = "1m"
	sub := strat.NewDeriveSub(&bindingSpec)
	sub.WarmupNum = warmup
	_, legs, err := engine.Of(job).Eng().ExpandDerivedSub(sub)
	if err != nil {
		result.BindingError = err.Error()
		return
	}
	resolved := make([]derive.Leg, len(legs))
	for i, leg := range legs {
		item := leg.Ins
		// a leg's market is the label of the market that lists the instrument ("" outside every market)
		label := ""
		if market := symbols.MarketOf(item); market != nil {
			label = market.Label
		}
		// the stream identity names the leg by its market label, exactly as the runtime binds it (ExpandDerivedSub)
		resolved[i] = derive.Leg{Symbol: item.Symbol, Exchange: item.Scope, Market: label}
		result.SourceLegs[i] = DerivedLeg{Source: leg.Source, Symbol: item.Symbol, Exchange: item.Scope,
			Market: label, SID: item.ID, Fields: leg.Fields}
	}
	result.Status = "bound"
	result.StreamID, result.StreamSID = program.Identity(spec, resolved)
}

// Markets are the markets of the runtime (label order), falling back to those of its symbol catalog; nil for a
// runtime without either.
func Markets(deps *bdata.RuntimeDeps) *exgmarket.Markets {
	if deps.Markets.Len() > 0 {
		return deps.Markets
	}
	if deps.Symbols != nil {
		return deps.Symbols.Markets()
	}
	return nil
}

// PreviewDerivedFields previews the declaration given as query fields; empty fields are ignored.
func PreviewDerivedFields(deps *bdata.RuntimeDeps, fields map[string]string) (*DerivedResult, error) {
	query := url.Values{}
	for key, value := range fields {
		if value != "" {
			query.Set(key, value)
		}
	}
	if len(query.Encode()) > MaxDerivedQuery {
		return nil, fail.New(414, "derived diagnostic query is too large")
	}
	result, err := PreviewDerived(deps, query)
	if err != nil {
		return nil, fail.Invalid("query", err.Error())
	}
	return result, nil
}
