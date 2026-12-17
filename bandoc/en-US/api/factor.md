---
title: "Factor and cross-sectional API"
---

This page covers `factor/core` (alias `fcore`), `factor/portfolio` (alias `fportfolio`), `factor/expr`, `factor/research` and `factor/runner`. See [Multi-factor strategies](../guide/factor.md) for configuration and workflows.

Root `backtest` / `trade` dispatch factor, time-series or mixed policies from one YAML `Spec`. Root `research`, `validate --spec`, `explain --spec` and `data archive` provide research, standalone expression compilation and archive conversion. The APIs below embed the factor engine in your own Go program.

| Package | Components | Responsibility |
| --- | --- | --- |
| factor/core, factor/portfolio | Plan, Session, Batch, VersionStore, Snapshot, Universe, RoundBarrier, TargetPortfolio, PortfolioTarget, PortfolioPolicy | Visibility snapshots, computation and lifecycle proposals |
| factor/expr | Spec, Compile, CompileNodes, Diagnose, CloneSpec | Startup compilation and complete declaration validation |
| factor/research | ComboSpec, ICHistory, LabelQueue, ManifestSpec, model/risk/experiment APIs | Matured research and artifacts separated from current inference |
| factor/backtest | Book | Approximate quantity accounting with allocation support |
| factor/runner | Config, Run, NewLive, ComputationGroup | Replay/live drivers |
| factor/account | AccountSink | Delivers targets to the shared account |

## Common technical indicators

Technical, order-flow and volatility-estimator functions have matching Go constructors and DSL names (for example `ATR` and `ts.atr`) and all support `Plan.Batch` and incremental `Session`. They cover moving averages and adaptive filters (SMA/RMA/WMA/DEMA/TEMA/HMA/KAMA/ALMA/TRIMA/ER/Kalman1D/Hurst), momentum and channels (RSI/ROC/MOM/CCI/MACD/BBands/Stoch/WillR/ATR/ADX/DMI/Aroon/Vortex/Donchian/Keltner/Supertrend/SAR/STC/Ichimoku/CHOP/NATR), volume and order flow (VWMA/OBV/MFI/CMF/ADL/ADOSC/VolumeDelta/CVD/RollingCVD/TakerBuyRatio) and OHLC volatility (ParkinsonVol/GarmanKlassVol/YangZhangVol). Operator names and arguments are in the [operator reference](../guide/factor.md#expression-operator-reference); formulas, lookbacks and missing-data rules are in the [indicator guide](https://github.com/banbox/banbot/blob/main/doc/factor_indicators.md).

`MACD(price,12,26,9)` returns line, signal and hist, written in the DSL as `ts.macd`, `ts.macd_signal` and `ts.macd_hist`, each taking all four arguments explicitly; `BBands(price,20,2,2)` returns upper, middle and lower. Periods are integers in `[1,10000]`, MACD requires fast < slow, and band multipliers must be finite and nonnegative. `ROC` returns a percentage while `Return` returns a ratio. An indicator advances once only when all inputs are valid; the invalid reason and the field type/NULL semantics of the original `DataSeries.Values` are retained. Windows count valid tuples, and cross-timeframe inputs need explicit asof sampling.

Other pointwise and cross-sectional constructors include `Where`, `Clip`, `Sign`, `Gt/Ge/Lt/Le`, `TsSum/TsRank/TsSkew/TsKurt/TsSlope/TsRSquare/TsCorr/TsCov/TsBeta`, `PctRank`, `CsMean/CsSum`, `SectorDemean/SectorZScore`, `QuantileGroupDemean/ZScore/Rank/PctRank`, and the cross-timeframe and benchmark readers `AsOfNode`, `SubTF`, `RefAssetField`, `AsOfRefAssetField` and `AsOfField`.

## Registration and compilation {#register}

The package-level `runner.Register*` functions act on the process registry `runner.Default()` (used by the CLI entry points). Embedders and tests that need isolation create their own `*runner.Registry` with `runner.NewRegistry(runner.DefaultBuiltins())` (or `NewDefaultRegistry()`), call the same-named methods on it and set `Config.Registry`; `Registry.Install(runner.Registration)` installs a pre-built registration.

`runner.RegisterDefinition(name string, builder runner.DefinitionBuilder) error` registers a Go graph. `DefinitionBuilder` is `func(runner.Config) (*fcore.Plan, research.ComboSpec, error)`. Duplicate names fail; momentum-vol is built in.

`runner.RegisterPortfolioBuilder(name string, builder runner.PortfolioBuilder) error` registers a uniquely versioned target generator. `PortfolioBuilder` is `func(fcore.Frame, fcore.Universe, fportfolio.PortfolioSpec, research.PortfolioDefinition) (*fportfolio.TargetPortfolio, []fportfolio.Diagnostic, error)`: it receives frozen inference and budget evidence, never labels. top-bottom-k-v1 is reserved. `research.PortfolioDefinition` is the portfolio part of the strategy configuration as a value: `Builder`, `BuilderConfigHash`, `K`, `LongNotional`/`ShortNotional`, `LongMinScore`/`ShortMaxScore`, `UnfilledSlotPolicy`, `AssetCap`, `DriftThreshold`, `Mode`, `Policy`/`PolicyParams`, and the `Rebalance`, `Selection`, `Holding`, `Transition`, `Allocation`, `Universe` blocks; build the returned target with `fportfolio.NewTargetPortfolio(spec, targets map[int32]float64)`.

`runner.RegisterPortfolioPolicy(name string, factory runner.PortfolioPolicyFactory) error` registers a complete stateful policy. Names include a version, such as `my-policy-v1`; duplicates fail. Each run/strategy receives a private instance from its factory. `lifecycle-v1` is built in. A builder supplies the ideal portfolio; a policy uses actual positions and pending evidence to propose an admissible target. Explicit builders retain their ideal weights when allocation is omitted.

`runner.CompileDefinition(c runner.Config)` uses the same definition resolution as replay/live. Config.Expressions is exclusive with Plan/Definition. Explicit schema, missing-data policy and operator versions define reproducible graph identity.

`expr.Diagnose(spec expr.Spec) []expr.Diagnostic` does the same compilation as `expr.CompileNodes` and returns the problems located in the declarations, without reading a database: `Diagnostic{Severity, Code, Path, Line, Column, Message}`, where `Severity` is `error` or `warning`, `Path` names the declaration (`outputs.alpha`, `lets.z`, `bindings.kline`, `params.k`), and `Line`/`Column` are 1-based positions inside the text of that declaration, 0 when the problem belongs to the declaration itself. The compiler stops at the first error, so at most one error is returned; a specification that compiles returns its warnings (such as `unknown_field`), and a clean one returns nothing.

## A compilable Go definition

Compile this entry in your strategy project before selecting CodeMomentumV1. It declares two native factor outputs and handles registration failure:

```go
package main

import (
    "fmt"
    "github.com/banbox/banbot/cli"
    fcore "github.com/banbox/banbot/factor/core"
    "github.com/banbox/banbot/factor/research"
    "github.com/banbox/banbot/factor/runner"
)

func buildMomentum(c runner.Config) (*fcore.Plan, research.ComboSpec, error) {
    if c.Factor.Source == "" || c.Factor.Field == "" || c.Factor.TimeFrame == "" || c.Factor.Window < 2 {
        return nil, research.ComboSpec{}, fmt.Errorf("source, field, timeframe and window >= 2 are required")
    }
    price := fcore.Positive(fcore.Field(c.Factor.Source, c.Factor.Field, c.Factor.TimeFrame))
    returns := fcore.Return(price, c.Factor.Window)
    plan, err := fcore.New().
        Add("momentum", fcore.ZScore(returns)).
        Add("momentum_rank", fcore.Rank(returns)).
        Compile()
    return plan, research.ComboSpec{
        Method: research.Equal,
        Columns: []string{"momentum", "momentum_rank"},
    }, err
}

func main() {
    if err := runner.RegisterDefinition("CodeMomentumV1", buildMomentum); err != nil {
        panic(err)
    }
    cli.RunCmd()
}
```

Replace the built-in policy with this declaration; retain the market/history/execution settings. definition and expressions are exclusive:

```yaml
run_policy:
  - name: custom_momentum
    engine: factor
    run_timeframes: [1h]
    params: {window: 24, k: 1}
    definition: CodeMomentumV1
```

## Simple registration and statistical arbitrage

`runner.RegisterFactor(name string, build func(runner.FactorContext) (runner.FactorSpec, error)) error` registers a simple cross-sectional factor. `FactorContext` provides node constructors such as `Open/High/Low/Close/Volume/Quote/BuyVolume`, `Field`, `SourceField`, `RefField`, `RefSourceField`, `SubTF` and `SectorCode` (described in the [guide](../guide/factor.md#cross-section-factor-in-one-call)), and `Params` reads parameters. Check both the registration error and `Params.Err()` in the builder. `FactorSpec.Outputs` contains named nodes; omitted Combine uses equal weights.

Statistical arbitrage registrations live in package `factor/strategies/statarb` (alias `fstatarb`) and take a `*runner.Registry` first (`runner.Default()` is the process-wide registry); see [Statistical Arbitrage & Carry](../guide/statarb.md):

| Function | Description |
| --- | --- |
| `RegisterPairs(rg *runner.Registry, name string, build func(*runner.Params) (fstatarb.PairsSpec, error)) error` | Fixed pairs; private builder and statistics state per run |
| `RegisterRollingPairs(rg *runner.Registry, name string, build func(*runner.Params) (fstatarb.RollingPairsSpec, error)) error` | Pairs re-selected with a formation plus trading period |
| `RegisterBaskets(rg *runner.Registry, name string, spec fstatarb.BasketsSpec) error` / `RegisterBasketsParams(rg *runner.Registry, name string, build func(*runner.Params) (fstatarb.BasketsSpec, error)) error` | 2 to 12-leg cointegration baskets |
| `RegisterResidualStatArb(rg *runner.Registry, name string, spec fstatarb.ResidualStatArbSpec) error` / `RegisterResidualStatArbParams(...)` | PCA / benchmark residual s-score |
| `BuildBasketsRegistration`, `BuildBasketsParamsRegistration`, `BuildResidualStatArbRegistration`, `BuildResidualStatArbParamsRegistration` | Return a `runner.Registration` so you can construct and test without the global registry |

`Params` offers `Float`, `Int`, `Bool`, `Err` and `Unused`, and no string reader. `fstatarb.Pair{Y, X}` uses the canonical symbols of the run.

In `factor/stat` (package name `stat`), `stat.NewRollingSpread(window int) (*RollingSpread, error)` exposes `Observe(x, y float64) (stat.SpreadPoint, bool)` for two log prices. `stat.NewBandTrader(cfg BandConfig) (*BandTrader, error)` exposes `Step(z float64) int` returning -1/0/+1. Use separate instances per spread. They do not depend on any engine, compute only statistics and direction, place no orders, and do not prove cointegration, synchronized fills or profitability.

`RegisterPortfolioFactory(name string, factory PortfolioFactory, validators ...PortfolioValidator)` supports mutable custom portfolio state. The validator only checks configuration and must not borrow accounts or start work. `PreparePortfolioConfig` creates a single-run instance after preflight; do not reuse it in another backtest. A missing leg requests pair closure and pauses it. Pairs explicitly marked unavailable for the entire window are skipped without reallocating their budgets.

## Configuration ownership

`runner.CloneConfig(c Config) (Config, error)` owns chunks, snapshot Universe lists/maps, expressions, combo, manifest and execution instruments. It preserves list order, duplicates and nil/empty distinctions. One JSON serialization check retains NaN/Inf rejection.

Plan, ComputationGroup, PortfolioBuilder, PolicyContext, HistoricalInput, ObserveBatch and the internal timeline remain borrowed. Copying opens no input/account and does not replace ValidateReplayConfig/ValidateLiveConfig. Owners keep borrowed services usable until all drivers Join. expr.CloneSpec, research.CloneComboSpec and research.CloneManifestSpec expose the corresponding container copies; policy maps, override pointers and policy_params are also copied.

## Lifecycle proposals and allocation targets

```go
type PortfolioPolicy interface {
    Propose(fportfolio.PortfolioContext, json.RawMessage) (fportfolio.PortfolioProposal, error)
}
```

This is the signature of `fportfolio.PortfolioPolicy`. PortfolioContext supplies a frozen Frame/Universe, ideal portfolio, PortfolioSpec, strategy NAV, read-only Positions/Marks, StateVersion, LedgerCursor and Previous. `Config.PolicyContext` can add visible Groups, Volatility, Beta, ForceExit, RebalanceDue, HoldingRules and TransitionRules. Explicit by_asset overrides take precedence over resolver rules, then defaults. Validate parameter artifacts with `research.ResolveParameters` before using their hash, manifest, training cutoff and availability.

`PositionEvidence.FirstFillTime` and FillEvents represent actual fills. Generating/admitting a target or submitting an order does not start holding age. PortfolioProposal returns Target, NextState, Reasons, AcceptanceID and ReconcileSIDs for cancellation of increasing orders. NextState must be valid JSON within `fportfolio.MaxPortfolioStateBytes`; custom opaque state does not use the built-in LifecycleState schema. A state-only proposal that changes its checkpoint also requires AcceptanceID.

`fportfolio.NewPortfolioTarget(spec, allocations)` creates an immutable, content-addressed version 1 target. Getters return owned copies. Each SID has an Allocation with a finite plain decimal string Value and one of these bases:

| Basis | Meaning |
| --- | --- |
| `nav-fraction` | Signed fraction of strategy NAV |
| `absolute-quantity` | Signed standard asset quantity, rather than contract count |

Full zeros omitted previous assets; Patch retains omitted targets. Identity includes strategy, account, budget, sequence, frozen snapshot and validity window; policies must preserve it. `PortfolioTargetFromWeights` converts a TargetPortfolio of weights into a target. `AsWeightPortfolio` accepts weight-only targets and rejects absolute quantities. Outputs consuming quantities implement `runner.AllocationOutput`; JSONL uses `allocation-decision` / `allocation-accepted`.

`runner.PolicySink` supplies PolicyEvidence and AcceptProposal. The weights Book supplies its own evidence/admission; events/live use the account owner. Pure research has no default position book: an embedding that enables a policy must supply an allocation-capable PolicySink. Ordinary CLI `research` cannot acquire this capability through YAML alone.

The owner atomically admits the plan, target and checkpoint with StateVersion/LedgerCursor fences. Changed evidence triggers a new proposal using the same frozen Frame. State-only changes also use a transaction. Repeated admission verifies content; conflicts fail. Recovery restores persisted sequences, checkpoint, previous target and fill provenance. Sending can fail after admission; the accepted receipt remains valid and cannot be rolled back or treated as a fill.

Live execution scope retains price/funding subscriptions for actual positions, pending orders and active cohorts. Leaving the selection Universe retains tail positions until zero and settled. Cohorts track aggregate execution contributions and conserve internal net transfers. Separate batch execution lots, strict per-batch fill deadlines and per-batch PnL are not provided.

See the [lifecycle guide](../guide/factor.md#independent-rebalancing-and-holding-lifecycle) for defaults, modes and examples. Without an explicit policy the weight-only target of the builder is used directly and the configuration identity contains no policy.

## Multiple horizons and historical combination

`ManifestSpec.Labels` accepts multiple executable-return horizons. Each captures execution prices, matures and reports unresolved labels independently, sharing a frozen Frame and bounded queues. ComboSpec.Label selects the label used for historical weights. If omitted with multiple labels, the shortest horizon wins, with name ordering for ties, and the choice enters the manifest. An omitted single label retains its existing identity.

Alongside equal/fixed/history-ic, methods include history-rank-ic, history-icir, history-rank-icir and history-ewma. MinSamples counts historical cross sections; MinPairs counts valid asset pairs per section. MinConfidence is an unadjusted mean/standard-error threshold. Decay is EWMA alpha, with zero selecting 0.2; Direction defaults to signed and accepts positive; Fallback defaults to equal and accepts fixed/error. Both insertion and weight selection check decision time, maturity and visibility. Live has no matured-history provider and rejects every history method.

ColumnMetrics.RankAutocorrelation compares adjacent reference sections; Decay() reports IC by horizon. Accumulator tracks column/label order independently, allowing older long-horizon decisions to mature after newer short-horizon ones. Use `research.HACMean(values, lag)` for overlapping returns, choosing lag from the actual sampling/holding period.

`research.Analysis{SchemaVersion, Quantiles, Strategies}` is the single-factor analysis of one factor run: IC, RankIC and IR per strategy, factor column and label horizon, the mean label return of each factor-value quantile and the turnover of the top quantile. It is aggregated from the per-decision evaluation reports of the run by the same `Accumulator`, so its means and IR equal the `Summary` of `run.json`; a number that is not available is null, never 0. `research.BuildStrategyAnalysis(strategyID string, reports []Report) (StrategyAnalysis, error)` builds the part of one strategy, and `tool factor-analysis RUN_DIR --json` prints the whole structure ([payload](../guide/cli_json.md#bot-tool-factor-analysis-json)).

## Native Go research extensions

| API | Purpose and boundary |
| --- | --- |
| `fcore.RobustZScore` / `MADWinsorize` / `MultiResidual` / `WeightedResidual` | Reference-fitted robust transforms and multi-exposure OLS/WLS; see [expressions](../guide/factor.md#robust-expressions-and-research-extensions) |
| `runner.ScanPortfolioTrials` | Bounded scans with isolated configuration/state; full-sample winners cannot be used in the past |
| `research.SelectParameters` / `ResolveParameters` | Independent episodes, group/global shrinkage and PIT artifacts, including candidate parameters in the content hash |
| `Register` / `Fit` / `Restore` of `research.Models` (`NewModels` / `DefaultModels`) | Private trainers per fit and feature-only Predictors; built-in ridge/OLS includes an unpenalized intercept |
| `VisibleTrainingRows` / `RollingWindows` | Decision-visible features, mature labels, purge/embargo and bounded rolling windows |
| `Models.Publish` / `Models.Load` | Temporary file, Sync/Rename publication and hash/PIT recovery; no automatic online training service |
| `runner.RegisterModelPortfolioBuilder` | Published-model selection builder with its config hash in StrategyHash; no visible model skips new targets |
| `risk.EstimateCovariance` / `risk.Optimize` (`pkg/stats/risk`) | Diagonal/shrinkage covariance, PSD checks and bounded projected optimization; reports feasibility, convergence and violations separately |
| `runner.RegisterRiskPortfolioBuilder` | Frozen risk builder configuration/hash; fitted matrices require SIDs, TrainingEnd and AvailableAt |
| `SummarizeLifecycles` / `SummarizeCapital` / `EstimateCapacityCost` / `Attribute` | Holding/exit delay, capital, cost and benchmark/stage attribution from caller-supplied verifiable events |
| `FactorRegistry` / `OpenTrialLedger` / `CompareTrials` / `RandomBaselineScores` | Versioned metadata, JSONL trials, separate training/out-of-sample metrics and repeatable random baselines |
| `NewResearchCache` | Byte-budget LRU with copied reads/writes and manifest/algorithm/schema/universe/revision/window identity |

Model builders produce predicted ideal portfolios. Lifecycle retain/dropout still uses the base score by default; supply matching predicted scores through PolicyContext when needed. Risk builders have no history state; turnover limits require a policy or risk.OptimizeSpec.Previous. Infeasible results must not become targets, and global optimality is not promised. Third-party ML/solver backends require registered extensions and are not default dependencies.

Reports do not infer fill age from target admission. Do not invent BatchID attribution when aggregate lots cannot prove it. Ordinary CLI does not automatically collect complete per-batch fill reports. Trial corruption/content conflicts refuse recovery and preserve the file; multiple processes require external owner serialization. CompareTrials does not select models by sorting out-of-sample performance.

Fuller Go examples are in `doc/factor_research_extensions.md`. Costs, capacity and model validity require independent out-of-sample validation.

## Replay and live

`runner.Run(ctx, c Config, sink Sink, out Output) (Result, error)` drives historical input (`RunMany` runs several configs that share computation). `runner.NewLive(ctx context.Context, c Config, sink Sink, clock func() int64, out Output) (*Live, error)` uses a caller-injected clock and reconciled account sink; it creates no market timer. `Observe(ctx, record)` accepts current versioned records and advances processing synchronously. An external source drives `Flush(ctx, decision)` / `FlushAt(ctx, decision, cutoff)` to complete rounds. `Stop` prevents new input; `Join` waits for accepted callbacks/computation before releasing shared Sessions. Shared computation does not merge targets, budgets or research state.

File paths: `Config.Files` (the data-directory root, settable by the host only) confines `Chunks[].Path` and `ArtifactPath`; `Run`/`RunMany` reject a configuration that names a path without a root, and `runner.WriteRunArtifact(files, path, artifact)` needs the root as well. Relative paths resolve below the data directory; `..`, absolute paths outside it and symbolic links leading out of it are rejected (`internal/fsroot`). `NewLive`, the paper and account sinks and `NewOrmFin`/`NewStorageFin`/`LoadStorageMembership` are the assembly API of embedding programs and not part of the [stable import set of strategies](../guide/strat_custom.md#sdk_imports).

Embedded data assembly uses the methods `CompileFactorsLivePlan`, `SubscribeFactorsLive`, `InstallFactorsLive` and `BindFactorsLive` of `*runtime.Runtime`. CLI defaults to Hub: omitted `execution.live_provider`, `banexg` or `hub` selects the local private socket. `runner.NewHubAccountSink` uses the Hub account application interface; robots do not own accounts.

Custom production embedding uses `entry.RegisterFactorLiveBinding(name, factory)` to provide transport, metadata, revision/funding and account evidence, and cannot mix with Hub in one robot. Live `env: dry_run` permits only Hub paper; `trade --dry-run` is historical replay. Live rejects all history combinations, source-event decisions and replay-only option/terminal settlement features. A completed real-venue production acceptance is not guaranteed. See [Shared accounts](../guide/execution.md) for operation and recovery.

## Data and output

VersionRecord retains event/visibility/reception times, revisions and typed Values. Snapshot getter copies are ownership boundaries; arbitrary columns and NULL must remain. Session and Batch differ in recursive-history semantics.

Manifest records code, plan, Universe, visibility, input references, labels and execution assumptions. It is not a raw-record clone. Result.Unresolved retains immature labels. Account event/posting Gob is the account audit output and the time-series orders.gob is an order report; they are not interchangeable.

## Result fields and report boundaries

`runner.Result` uses Go field names in `run.json` `Results[]` and `run-completed`. `Pairs` is collected at the end of pairs, rolling-pairs and basket replays only. `PairResult` contains Y/X, Episodes, EpisodeCount, PnL, Trades, Wins, WinRate, InMarketBars, Bars, PausedBars, AvgHoldBars, LastBeta, Turnover, Unavailable and UnavailableLeg. Episodes share a 400-record budget with at least 10 per pair, retaining earliest records; they may omit later history. `PairEpisode` contains StartMS, EndMS, Dir, EntryZ, ExitZ, Beta, Bars, Reason and PnL; Reason is exit/stop/maxhold/leg_missing/end.

Pair PnL uses each pair's decision weights and prices as a fraction of initial NAV, without allocated costs. `PairsGrossPnL` sums it. `PairsResidual = PairsNAVReturn - PairsGrossPnL` also includes delayed prices, weight drift and netting shared symbols. `PausedPeriods` counts rounds in which all pairs were paused and `IncompleteStreams` lists streams with incomplete input. `AllPairsUnavailable` identifies a run with no tradable pairs; its flat zero-trade NAV is not valid strategy evidence.

`Attribution` is generated only by the weights book, not events/live. Price changes produce LongPnL/ShortPnL; costs include Fees, Slippage, Funding and PITCost, with `FinalNAV - InitialNAV = LongPnL + ShortPnL - Fees - Slippage - Funding - PITCost + Residual`. Up to 20 TopSymbols are sorted by absolute Net. Net excludes account-level funding, so all symbol Net values sum to NAV change plus Funding. Pairs/Attribution can be absent when a run returns early with an error.

Setting `panel: none` under the policy's `research` only suppresses panel output, preserving events, in-memory summaries and book values; the default is all. See [Results](../guide/statarb.md#reading-the-results) for examples and interpretation.

## Other symbols of the stable set {#stable-rest}

`factor/core`, `factor/stat` and `factor/strategies/statarb` are in the [stable import set](index.md#stable) as whole packages; of `factor/runner`, `factor/research` and `factor/portfolio` only the listed names are. The stable names not mentioned above are grouped by purpose below; read a signature with `go doc github.com/banbox/banbot/factor/<package> <Name>`.

| Group | Names |
| --- | --- |
| `factor/core` graph construction | `New() *Builder` (`Add`, `Compile`), `Compile(outputs map[string]*Node) (*Plan, error)`, `MomentumVolatility`, `NewSession(plan *Plan) (*Session, error)`; input nodes `Field`, `Constant`, `RefAssetField`, `Fin`, `FinSourceField`, `Member`, `IndexMember`, `FlagMember`, `SectorCode`, `StaleFlag`, `Fresh`; custom nodes `Custom(version, inputs, evaluate)` and `Linear(inputs, weights)` |
| `factor/core` pointwise and window | `Add`, `Sub`, `Mul`, `Div`, `Pow`, `Min`, `Max`, `Abs`, `Neg`, `Log`, `Sqrt`, `Positive`, `Lag`, `EMA`, `StdDev`, `Highest`, `Lowest`, `DecayLinear`, `TsArgMax`, `TsArgMin`, `TsProduct`, `TsZScore`, `TR`, `ChaikinOsc`, `KAMABy`; the single-column forms of multi-output indicators `AroonUp`, `AroonDown`, `AroonOsc`, `DonchianUpper`, `DonchianMid`, `DonchianLower`, `KeltnerUpper`, `KeltnerMid`, `KeltnerLower`, `PlusDI`, `MinusDI`, `VortexPlus`, `VortexMinus`, `IchimokuBase`, `IchimokuConversion`, `SupertrendDir` |
| `factor/core` cross-section and groups | `Rank`, `ZScore`, `Winsorize`, `Quantile`, `Residual`, `GroupDemean`, `GroupZScore`, `GroupDemeanByField`, `GroupZScoreByField`, `SectorDemeanBy`, `SectorZScoreBy`, `SectorRankBy`, `SectorPctRankBy`, `QuantileGroupZScore`, `QuantileGroupRank`, `QuantileGroupPctRank` |
| `factor/core` data and state | `Frame`, `Universe`, `Snapshot`, `SnapshotSpec`, `SnapshotStatus`, `Freeze`, `Requirement`, `InputSpec`, `ScopedInputSpec`, `FinInputSpec`, `StreamKey`, `Record`, `RoundBarrier`, `RoundKey`, `RoundToken`, `SideInputs`, `FinSource`, `FinSet` (`NewFinSet`), `FinSweep` (`NewFinSweep`), `MembershipSource`, `Numeric`, `Number`, `Node`, `NodeSpec`, `SubTFContext`, `Stage`; `Validity` is `Valid`, `Missing`, `Null`, `NotNumeric`, `NonFinite`, `Stale` or `Warmup`, `NodeKind` is `TS`, `CS` or `GROUP`, `StageKind` is `StageTS` or `StageCS`; errors `ErrRoundStale`, `ErrRoundFrozen`, `ErrRoundExpired`, `ErrSnapshotIncomplete`, `SnapshotIncompleteError`; copies `CloneFrame`, `CloneUniverse`, `CloneSnapshotSpec`; limits `MaxExprWindow`, `MaxIndicatorPeriod` (both 10000), `MaxQuantileBuckets` (1000); fundamentals meta fields `FinFieldPeriodEnd`, `FinFieldPubMS`, `FinFieldAgeMS`, `FinIsMeta`, `FinRefText` |
| `factor/core` operator catalog | `Operators()`, `ExprNames()`, `ExprCatalog() []ExprHelp`, `LookupOp`, `LookupExpr`, `RegisterOp(def OpDef)`, `RegisterExprForm`, `OpDef`, `OpKind` (`OpPointwise`, `OpWindow`, `OpCrossSection`, `OpGroup`, `OpTechnical`), `ParamDef`, `ParamKind` (`ParamPeriod`, `ParamPositive`, `ParamNonNegative`, `ParamUnitInterval`, `ParamAny`), `ExprDef`, `ExprShape`, `ExprError`, `BatchFn`, `StepFn`, `ParseTimeFrameMS`, `SortedSIDs`, `ActiveFactorSIDs` |
| `factor/runner` configuration | `Config` embeds `InputConfig`, `DecisionConfig`, `AccountConfig` and `OutputConfig` (fields are promoted, so `c.Chunks` works); `Mode` is `Research`, `Weights`, `Events` or `Trade`; `PriceStream{Source, TimeFrame, Field}`, `ComputationContext`, `NewComputationGroup()`, `RunObservers`, `Builtins`; validation `ValidateStaticConfig`, `ValidateReplayConfig`, `ValidateLiveConfig`, plus `ResolveDecisionPortfolio` and `PreparePortfolioConfig` |
| `factor/runner` definition metadata and scans | `DescribeDefinition(name string) (DefinitionMetadata, bool)`, `DefinitionCatalog() (builders, portfolios []string)`, `DefinitionInput`, `DefinitionParameter`, `DeclaredSchema`, `ScanParameters` (`ParamPoint`, `ParamPointResult`), `PortfolioTrial`, `PortfolioTrialResult`, `NewPortfolioPolicy`, `RegisterPortfolioBuilderIdentity`, `ModelBuilderConfig`, `RiskBuilderConfig` |
| `factor/runner` output | `Output`, `JSONOutput`, `NavOutput`, `TargetAcceptedOutput`, `Sink`, `RunArtifact`, `RunArtifactOutput`, `SymbolContribution`, `IncompleteStream`, `UniverseDropItem`, `DashboardPair`, `DashboardStrategyPairs`, `FiniteOrNil` |
| `factor/runner` script hooks | `ScriptRef`, `ScriptHookOptions`, `ScriptHookAudit`, `ScriptHookEvent`, `ScriptHookStats`, `ScriptCall`, `ScriptCaller`, `CallPure`, `RegisterScriptPortfolio`, `ScriptPortfolioName`, `ScriptHookIdentity`, `NewScriptAudit`, `MarkScriptParamsUsed`, `ScriptSlotPortfolio`, `ScriptSlotEntryFilter`, `ScriptOnErrorAllow`, `ScriptOnErrorDeny` |
| `factor/portfolio` | `PortfolioSpec{StrategyID, AccountID, DecisionTime, ExecutableAt, ExpireAt, PlanSequence, SnapshotID, PlanHash, FactorPlanHash, UniverseVersion, Budget, Mode, Diagnostics}`, `FrozenBudget{Version, Currency, NAV}` (strategy NAV, not account equity, margin or leverage), `PortfolioMode` (`Full`, `Patch`), `Diagnostic{Code, Detail}`, `TargetPortfolio` (`Targets()`, `Notional(sid)`, `Spec()`, `ID()`; getters return copies) |
| `factor/stat` spreads and bands | `RollingSpread`, `SpreadPoint`, `SpreadEstimator` (`NewSpreadEstimator(cfg SpreadModelConfig)`, `SpreadEstimate`), the model names `SpreadModelLogOLS`, `SpreadModelRawOLS`, `SpreadModelTLS`, `SpreadModelRatio`, `SpreadModelReturnDiff`, `SpreadModelKalman`, `SpreadModelCopula`, `KalmanPair`, `KalmanObservation`, `RollingReturnCorr` (`NewRollingReturnCorr`), `BandTrader`, `BandConfig` (`BandModeReversion`, `BandModeMomentum`) |
| `factor/stat` tests and estimators | `AugmentedDickeyFuller` (`ADFSpec`, `ADFResult`), `EngleGranger`, `Johansen` (`JohansenSpec`, `JohansenResult`, `JohansenTraceCriticalValues`, `JohansenMaxEigCriticalValues`), `Regress` (`Regression`), `FitOU` (`OU`), `FitPCA` (`PCAModel`), `HurstExponent`, `KendallTau`, `MeanStd`, `NormCDF`, `NormInv`, `WilderRSI`, `FactorNeutralWeights` (`NeutralAllocation`) |
| `factor/stat` copulas and sampling | `CopulaFamily` (`CopulaGaussian`, `CopulaClayton`, `CopulaGumbel`, `CopulaFrank`, `CopulaEmpirical`, `CopulaAuto`, `ValidateCopulaFamily`), `CopulaConfig`, `CopulaPoint`, `RollingCopula` (`NewRollingCopula`), `CopulaTrader` (`NewCopulaTrader`), `CopulaConditionalCDF`, `EmpiricalCopulaConditionalCDF`, `CopulaLogDensity`, `CopulaParameterFromTau`, `CopulaProbitScore`, `FrankThetaFromTau`, `FrankDebye1`, `RankUniforms`; `EventSpan`, `EventUniqueness`, `SequentialBootstrap`, `ValidateSpans`; `RandomForest` (`RandomForestConfig`, `DefaultRandomForestConfig`, `TrainRandomForest`, `TrainSequentialBootstrapForest`, `RestoreRandomForest`) |
| `factor/strategies/statarb` | Specs `PairsSpec`, `RollingPairsSpec`, `BasketsSpec`, `BasketDef`, `ResidualStatArbSpec`, `Pair`; script entry points `RegisterScriptPairs`, `RegisterScriptRollingPairs`, `NewScriptEntryFilter`, `PairFilterContext` |
