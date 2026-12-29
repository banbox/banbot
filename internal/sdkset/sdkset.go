// Package sdkset is the single definition of the stable import set of strategy authors: which banbot packages a
// strategy project may import, whether the whole exported surface or only listed top-level names, and the
// snapshot of the exported symbols. The architecture guard (internal/archtest) enforces it and
// `banbot tool sdk-imports --json` exports it, both from the definitions here, so they cannot drift.
//
// Changing an exported name of these packages breaks every strategy project: the surface is snapshotted in
// sdk_import_set.txt, and a diff fails archtest.TestSDKImportSetSurface until the snapshot is regenerated on
// purpose:
//
//	UPDATE_SDK_SURFACE=1 go test ./internal/archtest/ -run TestSDKImportSetSurface
//
// Commit the regenerated file together with the migration note (bandoc strat_api_migration) of the change.
package sdkset

import (
	_ "embed"
	"maps"
	"slices"
	"sort"
	"strings"
)

// SchemaVersion is the version of the Export JSON shape.
const SchemaVersion = 1

// Module is the import path prefix of the banbot module.
const Module = "github.com/banbox/banbot"

// Package modes of the export.
const (
	// ModePackage: the whole exported surface of the package is stable.
	ModePackage = "package"
	// ModeSymbols: only the listed top-level names (and the methods of listed types) are stable.
	ModeSymbols = "symbols"
	// ModeModule: another module versioned by go.mod, not by the surface snapshot. (Packages of another module that
	// are narrowed to listed names are ModeSymbols with the full import path.)
	ModeModule = "module"
)

//go:embed sdk_import_set.txt
var snapshot string

// Packages is the stable import set: the package path below the module and the top-level names it is narrowed to
// (nil means the whole exported surface). banta (github.com/banbox/banta) is the indicator library of its own
// module and is not part of this list.
func Packages() map[string][]string {
	return map[string][]string{
		"strat":       nil, // TradeStrat, Spec, Handlers, StratJob, DataEvent, order options, AddStratGroup
		"strat/kit":   nil, // job / session helpers of time-series strategies
		"factor/core": nil, // fcore: Plan, Session, Batch, indicator graph
		// the factor definition and run API; the engine assembly (live runs, paper sinks and account sinks, storage-backed
		// fundamentals, membership loading) is not part of it
		"factor/runner": {
			"Config", "InputConfig", "DecisionConfig", "AccountConfig", "OutputConfig", "Mode", "PriceStream",
			"Research", "Weights", "Events", "Trade", "Params", "Registry", "Registration", "Default", "NewRegistry",
			"NewDefaultRegistry", "Run", "RunMany", "WriteRunArtifact", "RunArtifact", "RunArtifactOutput", "Result",
			"Output", "NavOutput", "TargetAcceptedOutput", "JSONOutput", "Sink", "PolicySink", "FactorContext",
			"FactorSpec", "PortfolioBuilder", "PortfolioFactory", "PortfolioPolicyFactory", "PortfolioValidator",
			"DefinitionBuilder", "DefinitionInput", "DefinitionMetadata", "DefinitionParameter", "ComputationContext",
			"ComputationGroup", "NewComputationGroup", "ScriptCall", "ScriptCaller", "ScriptHookAudit", "ScriptHookEvent",
			"ScriptHookOptions", "ScriptHookStats", "ScriptRef", "ScriptSlotEntryFilter", "ScriptSlotPortfolio",
			"ScriptOnErrorAllow", "ScriptOnErrorDeny", "PairResult", "PairEpisode", "DashboardPair",
			"DashboardStrategyPairs", "ParamPoint", "ParamPointResult", "PortfolioTrial", "PortfolioTrialResult",
			"Attribution", "SymbolContribution", "UniverseDropItem", "IncompleteStream", "AllocationOutput",
			"RunObservers", "Builtins", "ModelBuilderConfig", "RiskBuilderConfig", "CallPure", "CloneConfig",
			"CompileDefinition", "DeclaredSchema", "DefaultBuiltins", "DefinitionCatalog", "DescribeDefinition",
			"FiniteOrNil", "MarkScriptParamsUsed", "NewPortfolioPolicy", "NewScriptAudit", "PreparePortfolioConfig",
			"RegisterDefinition", "RegisterFactor", "RegisterModelPortfolioBuilder", "RegisterPortfolioBuilder",
			"RegisterPortfolioBuilderIdentity", "RegisterPortfolioFactory", "RegisterPortfolioPolicy",
			"RegisterRiskPortfolioBuilder", "RegisterScriptPortfolio", "ResolveDecisionPortfolio", "ScanParameters",
			"ScanPortfolioTrials", "ScriptHookIdentity", "ScriptPortfolioName", "ValidateLiveConfig",
			"ValidateReplayConfig", "ValidateStaticConfig",
		},
		"factor/stat":               nil,                                           // BandConfig and spread statistics used by specs
		"factor/strategies/statarb": nil,                                           // fstatarb: RegisterPairs / RegisterRollingPairs / RegisterBaskets...
		"factor/research":           {"ComboSpec", "Equal", "PortfolioDefinition"}, // + the PortfolioDefinition a portfolio builder receives
		// the contract of a custom portfolio builder (runner.PortfolioBuilder): the spec it receives and the target it returns
		"factor/portfolio": {"PortfolioMode", "Full", "Patch", "FrozenBudget", "PortfolioSpec", "Diagnostic", "TargetPortfolio", "NewTargetPortfolio"}, // the return type of a custom factor definition
		"config":           {"RunPolicyConfig"},
		"cli":              {"RunCmd"},
		// the data model of the engine: the types strategy code names and reads (an instrument, an order, a data
		// series, fundamentals rows, option contracts) with their constants and the few functions authors call. The
		// storage, catalog and session types of these packages are engine-side and not listed.
		"orm": {
			"AdjEvent", "AdjInfo", "CorpAction", "DBError", "DataRecord", "DataSeries", "ErrKind", "FrequencyKind",
			"InsFees", "InsRules", "Instrument", "RollRule", "SeriesBinding", "SeriesField", "SeriesInfo", "SeriesOHLCV",
			"StreamKey", "Subscription", "BarFamily", "BarField", "NewSeriesInfo", "RegisterAggRule",
			"RegisterFieldAdjRule", "AdjEventCorpAction", "AdjEventRoll", "AdjModeNone", "AdjModePost", "AdjModePre",
			"AdjScaleNone", "AdjScalePrice", "AdjScaleVolume", "BarAggFirst", "BarAggLast", "BarAggMax", "BarAggMin",
			"BarAggSum", "BarFamilyBond", "BarFamilyCrypto", "BarFamilyFX", "BarFamilyFuture", "BarFamilyStock",
			"BarFeedLimitLower", "BarFeedLimitRef", "BarFeedLimitUpper", "BarFeedPrevSettle", "BarFeedSettle",
			"BarFeedSettleOI", "CorpDividend", "CorpRights", "CorpSplit", "DayMS", "DefaultFundingRateTF",
			"DefaultOpenInterestTF", "DefaultPriceKlineTF", "ErrBackend", "ErrCanceled", "ErrConflict", "ErrNotFound",
			"ErrNotVisible", "ErrReadOnly", "ErrSchema", "FieldAccrued", "FieldAmount", "FieldFactor",
			"FieldGlobalLSRatio", "FieldLimitDown", "FieldLimitUp", "FieldOpenInterest", "FieldOpenInterestValue",
			"FieldPreClose", "FieldPreSettle", "FieldSettle", "FieldTakerLSVolRatio", "FieldTopLSAccRatio",
			"FieldTopLSPosRatio", "FieldYield", "FrequencyBar", "FrequencyEvent", "KindFuture", "KindOption", "KindPerp",
			"KindSpot", "KlineBuyVolume", "KlineClose", "KlineVolume", "ProjectionAll", "ProjectionDefault",
			"ProjectionSelected", "RollKindCalendar", "RollKindLead", "RollKindVenue", "RollReasonExpired",
			"RollReasonExpiry", "RollReasonInitial", "RollReasonLead", "ScopeCustom", "SeriesSourceDerived",
			"SeriesSourceFundingRate", "SeriesSourceIndexKline", "SeriesSourceKline", "SeriesSourceMarkKline",
			"SeriesSourceOpenInterest", "SeriesSourcePremiumKline",
		},
		"orm/ormo": {
			"InOutOrder", "ExOrder", "IOrder", "ExitTrigger", "TriggerState", "TPLadderRung", "TPLadderState",
			"FeeItems", "LedgerLeg", "OrderLedger", "InOutStatusMap", "InOutStatusDelete", "InOutStatusFullEnter",
			"InOutStatusFullExit", "InOutStatusInit", "InOutStatusPartEnter", "InOutStatusPartExit", "KeyStatusMsg",
			"OdActionEnter", "OdActionExit", "OdActionLimitEnter", "OdActionLimitExit", "OdActionStopLoss",
			"OdActionTakeProfit", "OdActionTrailing", "OdInfoActivePrice", "OdInfoArchiveKey", "OdInfoCallbackPct",
			"OdInfoClientID", "OdInfoLedger", "OdInfoLegalCost", "OdInfoLocalStopLoss", "OdInfoLocalTakeProfit",
			"OdInfoLocalTrailing", "OdInfoOCOGroup", "OdInfoReject", "OdInfoRetry", "OdInfoSLTP", "OdInfoSignalSid",
			"OdInfoSignalSymbol", "OdInfoStopAfter", "OdInfoStopBars", "OdInfoStopLoss", "OdInfoTakeProfit",
			"OdInfoTakeProfits", "OdInfoTrailingBest", "OdInfoTrailingID", "OdStatusClosed", "OdStatusInit",
			"OdStatusPartOK",
		},
		"orm/fin": {
			"FinCoverage", "FinCursor", "FinFieldRef", "FinKey", "FinMatrix", "FinRow", "FinTimeline", "FinView",
			"FinBalance", "FinCashflow", "FinIncome", "FinValuation", "FinColCurrency", "FinColExtra", "FinColPeriod",
			"FinColPeriodEnd", "FinColPubMS", "FinPeriodAnnual", "FinPeriodDaily", "FinPeriodQuarter", "FinPeriodReport",
			"FinPeriodTTM", "FinTimeFrame", "FinViewCur", "FinViewGrowth", "FinViewPrev", "FinViewYoY",
			"FinViewYoYGrowth", "SeriesSourceFinBalance", "SeriesSourceFinCashflow", "SeriesSourceFinIncome",
			"SeriesSourceFinValuation",
		},
		"orm/catalog": {"OptionChainQuery", "OptionContract"},
		// core: the hyperparameter distributions of RunPolicyConfig.Def/DefInt, and the constant vocabulary of the int
		// fields and options of the strat API (the direction of ExitReq.Dirt, the order type of strat.OrderType, the
		// dust quantity) with the two pure helpers that go with it. Nothing of the process state of core is listed.
		"core": {
			"PNorm", "PNormF", "PUniform", "Param",
			"OdDirtShort", "OdDirtBoth", "OdDirtLong",
			"OrderTypeEmpty", "OrderTypeMarket", "OrderTypeLimit", "OrderTypeLimitMaker", "IsLimitOrder",
			"AmtDust", "SplitSymbol",
		},
		// market/calendar: the session and calendar helpers (the btime helpers moved here, strat/migrate rewrites to them)
		"market/calendar": {
			"InUTCWindow", "SessionDayIndex", "SessionStartMS", "MinutesIntoSession", "IsNearSessionEnd", "BarInUTCWindow",
			"BarTouchesUTCWeekdays", "NormalizeDayMinutes", "UTCSessionWindow", "NamedSession", "MinuteMS", "HourMS", "DayMS",
			"MinutesPerDay", "DayOfWeekUTC", "ISODayOfWeekUTC", "DaysInMonthUTC", "DaysFromMonthStartUTC",
			"DaysBeforeMonthEndUTC", "WeekOfMonthUTC", "InMonthRangeUTC", "IsFirstBarOfPeriodUTC", "IsLeapYearUTC",
			"IsMonthlyExpiryDayUTC", "IsNthWeekdayOfMonthUTC", "IsTurnOfMonthUTC", "LastWeekdayOfMonthUTC",
			"NthWeekdayOfMonthUTC", "UTCCalendarParts", "Calendar", "FullDay",
		},
	}
}

// EngineOnly lists, per whole-package entry of Packages (nil names), the exported symbols that are engine API: they
// stay exported because the engine and its tests live in other packages, but they are not part of the stable set.
// Such an entry is exported in ModeSymbols with the remaining names (SurfaceNames), so a host that checks imports
// by symbol rejects them. Constructors of engine objects, the strategy registry's mutators and the lookups the
// engine does for itself belong here; a new exported name of such a package is stable unless it is listed.
func EngineOnly() map[string][]string {
	return map[string][]string{
		"strat": {
			"Kernel", "JobEngine", "RegisterStrategyResolver", "StrategyResolver", "UnregisterStrategy", "ReplaceStrategy",
			"NewJob", "NewPlanJob", "NewDataHub", "InvokeFactory", "LookupFactory", "PrepareStratPolicy", "CloneTradeStrat",
			"SnapshotStrategyFactories", "CheckCustomExits", "CheckJobInOutNum", "GetJobInOutNum", "CollectDataSubs",
			"CollectDataSubsWithSymbolState", "CollectFinSubs", "CollectWsSubs",
			// the host side of AI-proposed entries; a strategy uses Propose, Proposal and EnterProposal
			"ProposalAsk", "ProposalAnswer", "ProposalHost",
			// the entry funnel is the engine's own counter set for the site's zero-order diagnosis (BtSummary.EntryFunnel), not a strategy API
			"EntryFunnel", "FunnelHost", "FunnelKind", "FunnelKinds", "FunnelFromCounts", "FunnelMainBar", "FunnelWarmBar",
			"FunnelDataEvent", "FunnelRefMiss", "FunnelEnterCall", "FunnelEnterErr", "FunnelEnterWarm", "FunnelEnterBadOpts", "FunnelAuxDropped",
		},
	}
}

// SurfaceNames are the top-level names of the stable surface of a package: those of the snapshot.
func SurfaceNames(rel string) []string {
	seen := map[string]bool{}
	for _, sym := range ParseSnapshot(snapshot)[rel] {
		top, _, _ := strings.Cut(sym.Name, ".")
		seen[top] = true
	}
	return slices.Sorted(maps.Keys(seen))
}

// ExternalModules are imports of other modules a strategy may use as a whole next to the SDK: the indicator library
// banta and the numeric packages of gonum that real strategies and the engine's own statistics use (floats, mat,
// stat, stat/distuv, mathext: pure computation, no I/O or process or network handles). They are versioned
// by go.mod, not by the surface snapshot, and both halves of the reachability guard walk them
// (archtest.TestSDKExternalModulesAreClean). gonum's optimize is narrowed by name (ExternalSymbols); other gonum
// packages are not part of the stable set.
func ExternalModules() []string {
	return []string{
		"github.com/banbox/banta", "github.com/banbox/banta/tav",
		"gonum.org/v1/gonum/floats", "gonum.org/v1/gonum/floats/scalar", "gonum.org/v1/gonum/mat",
		"gonum.org/v1/gonum/mathext", "gonum.org/v1/gonum/stat", "gonum.org/v1/gonum/stat/distuv",
	}
}

// ExternalSymbols are packages of other modules that a strategy may use only by the listed top-level names (full
// import path to names), like the narrowed banbot packages: the exchange library banexg is the data types and
// constants of the venue vocabulary and the error and logging pair, never its exchange constructors, I/O or
// mutable package state; zap is the field constructors the logger takes. The surface is snapshotted next to the
// banbot packages, keyed by the full import path.
func ExternalSymbols() map[string][]string {
	return map[string][]string{
		// market data and order vocabulary: records and the constants of their string fields
		"github.com/banbox/banexg": {
			"Kline", "PairTFKline", "Trade", "TradeFee", "Fee", "Ticker", "OrderBook", "OdBookSide", "BookSnapshot",
			"NewOrderBook", "NewQuoteBook", "Order", "Position", "Market", "Precision", "MarketLimits", "Balances", "Asset",
			"BoolNull", "BoolFalse", "BoolTrue",
			"PrecModeDecimalPlace", "PrecModeSignifDigits", "PrecModeTickSize",
			"MarketSpot", "MarketMargin", "MarketLinear", "MarketInverse", "MarketOption", "MarketSwap", "MarketFuture",
			"MarginCross", "MarginIsolated", "PosModeHedge", "PosModeOneWay",
			"OdStatusOpen", "OdStatusPartFilled", "OdStatusFilled", "OdStatusCanceled", "OdStatusCanceling",
			"OdStatusRejected", "OdStatusExpired",
			"OdTypeMarket", "OdTypeLimit", "OdTypeStopMarket", "OdTypeStopLimit", "OdTypeTakeProfitLimit",
			"OdTypeTakeProfitMarket", "OdTypeTrailingStopMarket", "OdSideBuy", "OdSideSell",
			"PosSideLong", "PosSideShort", "PosSideBoth",
			"TimeInForceGTC", "TimeInForceIOC", "TimeInForceFOK", "TimeInForceGTX", "TimeInForceGTD", "TimeInForcePO",
			"TimeInForceDay",
		},
		// the error type of every API result and its codes (not PrintErr, the mutable error printer, nor UpdateErrNames)
		"github.com/banbox/banexg/errs": {
			"Error", "New", "NewFull", "NewMsg", "NewMsgNoStack", "CallStack",
			"CodeNetFail", "CodeNotSupport", "CodeInvalidRequest", "CodeAccKeyError", "CodeCredsRequired", "CodeSignFail",
			"CodeRunTime", "CodeMarketNotLoad", "CodeUnsupportMarket", "CodeSandboxNotSupport", "CodeInvalidResponse",
			"CodeMarshalFail", "CodeUnmarshalFail", "CodeParamRequired", "CodeParamInvalid", "CodeWsInvalidMsg",
			"CodeWsReadFail", "CodeConnectFail", "CodeInvalidTimeFrame", "CodePrecDecFail", "CodeBadExgName",
			"CodeIOWriteFail", "CodeIOReadFail", "CodeInvalidData", "CodeExpired", "CodeNetDisable", "CodeCancel",
			"CodeShutdown", "CodeTimeout", "CodeOOM", "CodeSystemBusy", "CodeUnauthorized", "CodeForbidden",
			"CodeDataNotFound", "CodeServerError", "CodeNoTrade", "CodeRateLimit", "CodeTemporarilyBanned",
			"CodeExecutionUnknown", "CodeExchangeError", "CodeSymbolInvalid", "CodeMarketUnavailable", "CodeOrderNotFound",
			"CodeOrderRejected", "CodeInsufficientFunds", "CodeInsufficientMargin", "CodeRiskLimit",
			"CodePositionModeConflict", "CodeReduceOnlyRejected", "CodeDuplicateRequest", "CodeNoChange",
			"CodeAccountRestricted", "CodeStreamExpired", "CodeOrderWouldTrigger", "CodeOrderNotCancelable",
			"CodeLeverageInvalid", "CodePrecisionViolation",
		},
		// the logger every banbot component writes through (not Setup, ReplaceGlobals, SetLevel or the file capture)
		"github.com/banbox/banexg/log": {"Debug", "Info", "Warn", "Error", "Type", "MLogger", "Ctx", "With"},
		// the structured-log fields of the logger calls (not zap.Config, zap.Open or zap.ReplaceGlobals)
		"go.uber.org/zap": {
			"Field", "String", "Strings", "Int", "Ints", "Int32", "Int64", "Int64s", "Uint", "Uint32", "Uint64", "Float32",
			"Float64", "Float64s", "Bool", "Bools", "Duration", "Time", "Error", "Errors", "NamedError", "Any", "Stringer",
			"Binary", "ByteString", "Namespace", "Skip",
		},
		// the optimizers of gonum: everything of the package except Printer / NewPrinter, the recorder that holds a
		// write handle (its Writer field is the process's standard output). A strategy that wants the progress of a
		// run implements optimize.Recorder itself.
		"gonum.org/v1/gonum/optimize": {
			"Minimize", "Problem", "Settings", "Result", "Location", "Stats", "Status", "NewStatus", "Statuser", "Operation",
			"Method", "Task", "Available", "Converger", "FunctionConverge", "NeverTerminate", "Recorder",
			"BFGS", "LBFGS", "CG", "CGVariant", "DaiYuan", "FletcherReeves", "HagerZhang", "HestenesStiefel",
			"PolakRibierePolyak", "CmaEsChol", "GradientDescent", "GuessAndCheck", "ListSearch", "NelderMead", "Newton",
			"Linesearcher", "LinesearchMethod", "NextDirectioner", "Backtracking", "Bisection", "MoreThuente",
			"StepSizer", "ConstantStepSize", "FirstOrderStepSize", "QuadraticStepSize",
			"ArmijoConditionMet", "StrongWolfeConditionsMet", "WeakWolfeConditionsMet",
			"ErrFunc", "ErrGrad", "ErrLinesearcherBound", "ErrLinesearcherFailure", "ErrMissingGrad", "ErrMissingHess",
			"ErrNoProgress", "ErrNonDescentDirection", "ErrZeroDimensional",
			"NotTerminated", "Success", "Failure", "FunctionThreshold", "FunctionConvergence", "GradientThreshold",
			"StepConvergence", "FunctionNegativeInfinity", "MethodConverge", "IterationLimit", "RuntimeLimit",
			"FunctionEvaluationLimit", "GradientEvaluationLimit", "HessianEvaluationLimit",
			"NoOperation", "InitIteration", "PostIteration", "MajorIteration", "MethodDone", "FuncEvaluation",
			"GradEvaluation", "HessEvaluation",
		},
	}
}

// Snapshot is the text of sdk_import_set.txt: one `pkg kind name` line per exported symbol of the stable set.
func Snapshot() string { return snapshot }

// SnapshotFile is the file name of the surface snapshot inside this package directory.
const SnapshotFile = "sdk_import_set.txt"

// Allowed reports whether a strategy source may import path: the standard library, the stable set, the external modules, and the author's own packages (anything outside banbot and its sibling modules).
func Allowed(path string) bool {
	first, _, _ := strings.Cut(path, "/")
	if !strings.Contains(first, ".") {
		return true // standard library
	}
	if slices.Contains(ExternalModules(), path) {
		return true
	}
	if _, ok := ExternalSymbols()[path]; ok {
		return true
	}
	prefix := Module + "/"
	if !strings.HasPrefix(path, prefix) {
		// banbot itself is "github.com/banbox/banbot"; other banbox modules are listed above, anything else is
		// the author's (or a third party's) package
		return !strings.HasPrefix(path, "github.com/banbox/banexg") && !strings.HasPrefix(path, "github.com/banbox/banta") &&
			path != Module
	}
	rel := strings.TrimPrefix(path, prefix)
	_, ok := Packages()[rel]
	return ok
}

// Symbol is one exported name of a stable package. Kind is func, type, const, var or method (Name is then
// Type.Method).
type Symbol struct {
	Kind string `json:"kind"`
	Name string `json:"name"`
}

// Package is one entry of the export.
type Package struct {
	ImportPath string `json:"import_path"`
	Mode       string `json:"mode"`
	// Names is the narrowing list of ModeSymbols packages (top-level names); Symbols is the full pinned surface
	// (ModePackage and ModeSymbols only; the Names of an external package are listed under its full import path).
	Names   []string `json:"names,omitempty"`
	Symbols []Symbol `json:"symbols,omitempty"`
}

// Export is the machine-readable stable import set (`banbot tool sdk-imports --json`): the contract a consumer
// syncs its allowlist from. Packages are sorted by import path and symbols by kind and name.
type Export struct {
	SchemaVersion int       `json:"schema_version"`
	Module        string    `json:"module"`
	Packages      []Package `json:"packages"`
}

// ParseSnapshot reads the surface snapshot into symbols per package path.
func ParseSnapshot(text string) map[string][]Symbol {
	out := map[string][]Symbol{}
	for _, line := range strings.Split(strings.TrimSpace(text), "\n") {
		f := strings.Fields(line)
		if len(f) != 3 {
			continue
		}
		out[f[0]] = append(out[f[0]], Symbol{Kind: f[1], Name: f[2]})
	}
	return out
}

// Build assembles the export from the definitions and the embedded snapshot.
func Build() Export {
	syms := ParseSnapshot(snapshot)
	exp := Export{SchemaVersion: SchemaVersion, Module: Module}
	for rel, names := range Packages() {
		p := Package{ImportPath: Module + "/" + rel, Mode: ModePackage, Symbols: syms[rel]}
		if len(names) > 0 {
			p.Mode, p.Names = ModeSymbols, slices.Sorted(slices.Values(names))
		} else if len(EngineOnly()[rel]) > 0 {
			p.Mode, p.Names = ModeSymbols, SurfaceNames(rel)
		}
		sort.SliceStable(p.Symbols, func(i, j int) bool {
			a, b := p.Symbols[i], p.Symbols[j]
			return a.Kind < b.Kind || a.Kind == b.Kind && a.Name < b.Name
		})
		exp.Packages = append(exp.Packages, p)
	}
	for path, names := range ExternalSymbols() {
		p := Package{ImportPath: path, Mode: ModeSymbols, Names: slices.Sorted(slices.Values(names)), Symbols: syms[path]}
		sort.SliceStable(p.Symbols, func(i, j int) bool {
			a, b := p.Symbols[i], p.Symbols[j]
			return a.Kind < b.Kind || a.Kind == b.Kind && a.Name < b.Name
		})
		exp.Packages = append(exp.Packages, p)
	}
	for _, path := range ExternalModules() {
		exp.Packages = append(exp.Packages, Package{ImportPath: path, Mode: ModeModule})
	}
	sort.Slice(exp.Packages, func(i, j int) bool { return exp.Packages[i].ImportPath < exp.Packages[j].ImportPath })
	return exp
}
