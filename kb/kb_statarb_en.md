# banbot Statistical Arbitrage: Pairs Strategy, Numerical API, and Research Run Contract

Prerequisite: you have already read the time-series strategy doc (DataSeries/Kline, public types, common config) and the cross-sectional factor doc (runner, common YAML fields, Frame, portfolio, Full/Patch, `Params`, `RegisterDefinition`/`RegisterPortfolioFactory`, common live-trading constraints, price streams and expiry defaults). This document covers only statistical-arbitrage-specific content.

## 0. Overview and Terminology

The single pipeline: **visible data → training (offline, frozen) → current-period signal → target portfolio → fill and account evidence**.

| Stage | Output |
| --- | --- |
| Training (caller Go code, reads training interval only) | β/α, residual scale, thresholds, holding period, candidate parameters |
| Freeze (write YAML `params`, enters manifest hash; or ParameterArtifact/ModelArtifact) | Immutable parameters |
| Signal (runner computes online each decision round) | Per-pair z-score, stateful position ±1/0 |
| Target (`RegisterPairs` / `RegisterRollingPairs` / `RegisterBaskets` / `RegisterResidualStatArb` builder outputs an immutable `fportfolio.TargetPortfolio`: `ID()` is a content hash, `Targets()` returns a SID→NAV-fraction copy) | Target weights, diagnostic codes |
| Evidence (Weights/Events ledger and its output files) | Fills, fees, funding |

Terms: `Y` is the explained leg (bought when going long the spread); `X` is the explanatory leg (sold when going long the spread); `z` = spread residual / residual standard deviation; `β` is the log-regression slope (elasticity); decision bar = the closed K-line corresponding to `run_timeframes`. Statistical functions do not read the clock, account, or exchange; data is passed in via `DataSeries.Values`, preserving type and NULL; missing values must be explicitly excluded and must not be treated as 0.

## 1. Look-ahead Prevention and Visibility Rules

1. Selecting pairs, selecting direction, and fitting β/α/residual scale/thresholds/holding period/parameter candidates: use only observations with `EndAt <= TrainEnd` and `AvailableAt <= freeze time`. `factor/stat` and `lab/chan` numerical functions do no time filtering; the caller must trim.
2. **Pair-pool selection is part of training**: backtesting "cointegrated pairs" picked from the full sample is selection bias.
3. `research.SelectParameters` keeps only observations with `BeginAt >= TrainStart`, `EndAt <= TrainEnd`, `AvailableAt <= spec.AvailableAt`, and validates only the kept rows for `SID>0`, non-empty `Candidate`, `EndAt > BeginAt`, `AvailableAt >= EndAt`, finite `NetReturn`. `research.ResolveParameters(artifacts, asof, manifestID)` accepts only artifacts whose `ManifestID` matches, `AvailableAt <= asof`, `TrainEnd < asof`, and whose ID is a content hash; it picks the one with the latest AvailableAt (ties go to the larger ID); no visible artifact or a corrupt one yields an error.
4. Online `RollingSpread` uses only the current and past closed bars; the window fit includes the current bar (closed at decision time) and excludes future bars.
5. Execution uses only prices after the decision, after `LatencyMS`, and strictly later than the decision time; Events needs a tick or 1m stream (K-line OHLC cannot reconstruct the intrabar path); `DecisionDelayMS` postpones the visibility cutoff.
6. `KalmanPair.Observe`'s `Error`/`Variance` are the **pre-update** predictive innovation and can be used directly as the current-period standardized residual; `FitKalmanNoise`'s Q/R may only be fit on training samples and frozen.
7. A static SQL latest-value table may only declare `data.pit_policy: static-approximation`; strict PIT requires an immutable archive or a versioned-page provider with evidence.
8. Test-window results must not be used for parameter selection; `asof` only guarantees visibility and does not prevent manual peeking followed by parameter changes; such changes count toward the number of trials.
9. Cointegration test statistics must be compared with critical values matching the deterministic terms (3.1), not ordinary ADF/normal tables.
10. Numerically valid (finite, identifiable, converged) ≠ significant or profitable.

## 2. Pairs Strategy: `fstatarb.RegisterPairs`

### 2.1 Signature and Types

```go
func RegisterPairs(rg *runner.Registry, name string, build func(*runner.Params) (PairsSpec, error)) error
type Pair struct{ Y, X string }          // exactly the symbol in the run SIDMap, e.g. "ETH/USDT:USDT" or spot "BTC/USDT"
type PairFilterContext struct {
    DecisionTime      int64
    Pair              Pair
    ProposedSide      int                // +1 (long Y / short X) or -1 (short Y / long X)
    Z, Beta, HalfLife float64            // current spread z (or copula probit score), notional β, FitOU half-life (NaN if unavailable)
    RollingCorr       float64            // 1-bar log-return Pearson correlation over CorrWindow (NaN if unavailable)
    Hurst, SpreadRSI  float64            // current spread window Hurst in [0,1] and Wilder RSI in [0,100] (NaN if unavailable)
    CopulaProbYGivenX float64            // P(U<=u | V=v) when SpreadModel=="copula" (NaN otherwise)
    CopulaProbXGivenY float64            // P(V<=v | U=u) when SpreadModel=="copula" (NaN otherwise)
    FeaturesY         map[string]float64 // valid finite feature values for leg Y at step t (helper ctx.FeatureY(name))
    FeaturesX         map[string]float64 // valid finite feature values for leg X at step t (helper ctx.FeatureX(name))
}
type PairsSpec struct {
    Pairs             []Pair
    Field             string                                      // kline field, default "close"
    Window            int                                         // regression/copula/warmup window (decision bars), >= 3
    Band              stat.BandConfig                       // see 2.3 (Entry/Exit may be 0 when SpreadModel=="copula")
    Gross             float64                                     // base notional per pair as fraction of strategy NAV; 0 = 1/len(Pairs)
    LongOnlySpot      bool                                        // block spread entries that would short a spot leg (SpotSIDs / Valuation=="spot")
    MinBeta           float64                                     // minimum entry notional β floor (>=0), see 2.4
    AllowNegativeBeta bool                                        // default false (requires entry notional β > max(0, MinBeta))
    DynamicExitZ      bool                                        // default false (linear models evaluate holding exit/stop z on frozen slope)
    DriftBand         float64                                     // holding-period L1 weight drift buffer (>=0, 0 disables)
    WeightMode        string                                      // ""/"equal" (default fixed Gross) or "inverse_vol" (1/ScaleStd risk parity)
    MaxPairGross      float64                                     // per-pair gross cap [0,1] under inverse_vol; 0 defaults to min(TotalGross, 2*Gross)
    SpreadModel       string                                      // ""/"log_ols" (default), "raw_ols", "tls", "kalman", "ratio", "return_diff", "copula"
    Copula            stat.CopulaConfig                     // copula family & probability thresholds for "copula" (see 3.2)
    KalmanDelta       float64                                     // state-transition noise ratio in (0,1) for "kalman"; 0 defaults to 1e-4
    KalmanVe          float64                                     // observation noise variance (>0) for "kalman"; 0 defaults to 1e-3
    DynamicHedge      bool                                        // default false (freeze entry β); true updates open hedge ratio online
    MinHalfLife       float64                                     // optional online entry FitOU DiscreteHalfLife floor (>=0, in bars)
    MaxHalfLife       float64                                     // optional online entry FitOU DiscreteHalfLife ceiling (>=0, 0 disables)
    MinRollingCorr    float64                                     // optional online entry 1-bar log-return correlation floor [0,1] (0 disables)
    CorrWindow        int                                         // correlation window in bars (>=4); defaults to Window when MinRollingCorr>0 and 0
    MinHurst          float64                                     // optional online entry spread Hurst floor [0,1] (requires Window>=8)
    MaxHurst          float64                                     // optional online entry spread Hurst ceiling [0,1] (e.g. 0.5 for reversion)
    SpreadRSIPeriod   int                                         // optional spread Wilder RSI period (>=2, Window >= Period+1)
    SpreadRSIUpper    float64                                     // short-spread (reversion) RSI floor in (0,100), defaults to 70 when Period>0
    SpreadRSILower    float64                                     // long-spread (reversion) RSI ceiling in (0,100), defaults to 30 when Period>0
    ExtraFeatures     func(FactorContext) map[string]*fcore.Node // optional per-leg custom factor DAG feature columns
    FeatureExprs      map[string]string                           // optional per-leg expression feature columns (binding alias kline)
    EntryFilter       func(PairFilterContext) bool                // optional zero-lookahead entry hook (never blocks open exits/stops)
}
```

`Params` (`Float/Int/Bool/Err/Unused`) is described in the cross-sectional factor doc; related behavior: `Int` errors on fractional values rather than truncating; `Bool` accepts only 0/1; `Unused()` ignores `window` and `k`, and **is not executed automatically**: you must check it in build and return an error, otherwise misspelled parameter names silently fall back to defaults. **There is no string-reading method**, so `Pairs` and `Field` cannot be parameterized via YAML; different symbol combinations must register different names.

`build` is called multiple times in the same run (definition compilation, pre-check, factory creation); it must be a pure function with no IO/global side effects.

Registration occupies the definition name `name` and the factory name `name-pairs-v1` (neither may already be registered; the definition name is registered first, so if the factory fails the definition name is already taken). The builder is bound automatically; YAML needs only `name`; an explicit `portfolio.builder` takes precedence.

### 2.2 Validation (after build returns)

Empty `build`/`name` → registration fails; non-empty `Params.Err()` → that error is returned; `Field==""` → `"close"`; `len(Pairs)==0`, `Window<3` (`Window>=4` with half-life gate, `Window>=8` with Hurst gate, `Window>=SpreadRSIPeriod+1` with spread RSI gate), `Band.Validate()` failure (under `SpreadModel=="copula"`, `Band.Entry/Exit` may be 0 and are derived from `Copula` probabilities) → error; `Gross==0` → `1/len(Pairs)`; `Gross<=0` or `Gross*len(Pairs) > 1+1e-9` → error (total exposure must not exceed NAV); `MinBeta<0`, `DriftBand<0`, `MinHalfLife<0`, `MaxHalfLife<0` (or `0<MaxHalfLife<MinHalfLife`), or non-finite → error; `MinRollingCorr` outside `[0,1]` or invalid `CorrWindow` (`>=4` when enabled) → error; `MinHurst/MaxHurst` outside `[0,1]` or `0<MaxHurst<MinHurst` → error; `SpreadRSIPeriod==1` or `<0`, `SpreadRSIUpper/Lower` outside `[0,100)` or `Lower>=Upper` → error; `SpreadModel` other than `""`/`"log_ols"`/`"raw_ols"`/`"tls"`/`"kalman"`/`"ratio"`/`"return_diff"`/`"copula"` or invalid `Copula` → error; `KalmanDelta` outside `(0,1)` (0 defaults to `1e-4`) or `KalmanVe<=0` (0 defaults to `1e-3`) → error; `WeightMode` other than `""`/`"equal"`/`"inverse_vol"` → error; `MaxPairGross` outside `[0,1]` or non-finite → error; empty/nil/duplicate `ExtraFeatures`/`FeatureExprs` → compile error; `Y==""`/`X==""`/`Y==X` → error; Y/X not in the run `SIDMap` (and not in `UnavailableSymbols`) → error when constructing the portfolio builder (`PreparePortfolioConfig`, before resource assembly).

Tradability is not checked at construction time (see 2.4).

### 2.3 Stateful Signal Machine: `stat.BandConfig` / `BandTrader`

```go
type BandConfig struct {
    Entry, Exit, Stop float64
    MaxHold           int    // decision rounds, 0 disables
    LongOnly          bool   // forbid shorting the spread (-1)
    ShortOnly         bool   // forbid going long the spread (+1)
    Mode              string // ""/"reversion" (default mean-reversion) or "momentum" (breakout trend-following)
}
func (c BandConfig) Validate() error
func (c BandConfig) CloseReason(prevPos int, z float64) string
func NewBandTrader(cfg BandConfig) (*BandTrader, error)   // one instance per spread
func (b *BandTrader) Step(z float64) int                  // -1/0/+1
func (b *BandTrader) Position() int
```

Validation: `Mode` in `""`/`"reversion"`/`"momentum"`; thresholds finite; `Entry>0`; `0<=Exit<Entry`; `Stop==0 or Stop>Entry` under `"reversion"`, `Stop==0 or Stop>Exit` under `"momentum"`; `MaxHold>=0`; LongOnly and ShortOnly mutually exclusive. **No built-in threshold defaults** (the 2 in `p.Float("entry", 2)` is the caller's choice).

State transitions:
1. Each `Step` first: if `blocked` and `|z|<=Exit` → clear it.
2. Non-finite z: return the current position, state unchanged.
3. `"reversion"` (default mean-reversion):
   - Holding: `held++`, then by priority: `Stop>0 and |z|>=Stop` → close and set `blocked`; `|z|<=Exit` (reversion with `Exit==0`: z crosses zero) → close (does not set blocked); `MaxHold>0 and held>=MaxHold` → close and set `blocked`.
   - Flat: `blocked` or `|z|>=Stop` (Stop>0) → stay 0; otherwise `z<=-Entry` → +1 (long spread), `z>=Entry` → -1 (short spread), subject to LongOnly/ShortOnly.
4. `"momentum"` (relative-strength breakout):
   - Holding: `held++`, then by priority: `Stop>0` and reverse breakdown (`pos>0 && z<=-Stop` or `pos<0 && z>=Stop`) → close and set `blocked` (`stop`); pullback to mean band (`pos>0 && z<=Exit` or `pos<0 && z>=-Exit`) → take-profit close (`exit`, not blocked); `MaxHold>0 and held>=MaxHold` → close and set `blocked` (`maxhold`).
   - Flat: `blocked` → stay 0; otherwise `z>=Entry` → +1 (long spread breakout), `z<=-Entry` → -1 (short spread breakdown), subject to LongOnly/ShortOnly; a position never flips direction in a single step.

`blocked`: after a stop-loss/expiry close, re-entry is allowed only once z returns to `[-Exit,Exit]`.

### 2.4 Runtime Semantics (each decision round)

Each pair holds a private `SpreadEstimator` (7 `SpreadModel` modes), `BandTrader` (or `CopulaTrader`), rolling return-correlation tracker, frozen notional β and model slope, latest dimensionless `ScaleStd`, position, and prior held-weight baseline.

**Supported `SpreadModel` values**:
- `""` / `"log_ols"` (default): rolling OLS on log prices `ln(Y) = α + β·ln(X)`, `NotionalBeta = β`.
- `"raw_ols"`: rolling OLS on raw prices `Y = α + β_raw·X` (1 unit of Y hedged by `-β_raw` units of X), converted to dollar-notional hedge ratio `NotionalBeta = β_raw · (priceX / priceY)` with `ScaleStd = Std / priceY`.
- `"tls"`: symmetric orthogonal (Deming / Total Least Squares) regression on log prices satisfying `β_YX · β_XY = 1` and `Z_YX = -Z_XY` when Y and X are swapped.
- `"kalman"`: state-space random-walk filter (`stat.KalmanPair`, `ProcessVariance = KalmanDelta/(1-KalmanDelta)`, `ObservationVariance = KalmanVe`), activated after `Window` warmup bars using pre-update one-step innovation `Z = Error / sqrt(Variance)`; supports `DynamicHedge: true` to update open hedge ratios continuously.
- `"ratio"`: rolling price ratio `R = Y/X` Bollinger z-score `(R - mean)/std` with fixed equal dollar-neutral `NotionalBeta = 1.0` (`wY = +0.5·pos·G, wX = -0.5·pos·G`).
- `"return_diff"`: rolling cumulative return difference `(Y/Y_0) - (X/X_0)` z-score with fixed equal dollar-neutral `NotionalBeta = 1.0`.
- `"copula"`: zero-lookahead rolling mid-rank marginals `u_t = (less + 0.5·eq)/N ∈ (0,1)` (`u` for Y, `v` for X) over `Window`, supporting `Copula.Family` in `""`/`"auto"` (default log-likelihood/AIC selection with clean fallback to `gaussian`/`frank` when `τ<=0`), `"empirical"`, `"gaussian"`, `"clayton"`, `"gumbel"`, and `"frank"`, hedged by rolling log-OLS `NotionalBeta = β`. Under reversion mode, opening long spread `+1` requires both `P(U<=u|V=v) <= LowerProb` (default `0.05`) and `P(V<=v|U=u) >= 1-LowerProb`; opening short spread `-1` requires both `P(U<=u|V=v) >= UpperProb` (default `0.95`) and `P(V<=v|U=u) <= 1-UpperProb`; open positions exit once conditional probabilities enter or cross `[0.5-ExitBand, 0.5+ExitBand]` (`ExitBand` default `0`).

Each round:

| Step | Condition | Behavior | Diagnostic code |
| --- | --- | --- | --- |
| a | Y/X `pairs-log-v1` value missing or not Valid (including price<=0) | Pause the pair and reset return-corr anchor; close any open position immediately and reset state machine (`leg_missing`) | `pair-input-missing` / `pair-closed-missing-leg` |
| b | `SpreadEstimator.ObserveLog` not ready (window/warmup incomplete, zero variance, non-finite) | Skip; do not advance state machine | `pair-warmup` |
| c | Ready, a leg is not tradable, current position 0 | Do not open; do not advance state machine | none |
| c2 | Ready, current position 0, state machine previews an entry (`proposed = ±1`) that fails any entry gate (notional β, `MinRollingCorr`, `MinHalfLife/MaxHalfLife`, `MinHurst/MaxHurst`, `SpreadRSI`, or `EntryFilter`) | Block entry, keeping position 0 without mutating state machine (non-entry steps still advance to clear `blocked`) | none |
| d | Ready, current position non-zero | **Never blocked by entry gates**: advance state machine using `EvalFrozenZ` (or current copula conditional probabilities) and close per rules | none |
| e | After `Step` opens a position (or holds with `DynamicHedge: true` passing β guard) | Record/update notional `β = est.NotionalBeta` | none |
| f | No pair is ready (and none closed for a missing leg) | Return nil target + `pairs-not-ready` | `pairs-not-ready` |
| g | Otherwise | Compute target weights for every pair with position≠0 using `WeightMode` and `DriftBand`; non-empty diagnostics attach to the target | this round's diagnostics |

Weights (`pos∈{-1,0,+1}`, `G` = allocated notional for that pair, `β` the frozen value, `N=1+|β|`): ideal weights `idealW_Y = pos·G/N`, `idealW_X = -pos·G·β/N`.
- **Cross-pair sizing (`WeightMode`)**: `""`/`"equal"` gives each open pair fixed `G = Gross`; `"inverse_vol"` allocates `TotalGross = Gross × availablePairs` across open pairs inversely proportional to `point.Std`, water-filling per-pair caps at `MaxPairGross` (default `min(TotalGross, 2*Gross)` when 0) and keeping total exposure strictly `<= 1`.
- **Holding drift buffer (`DriftBand > 0`)**: when `pos == prevPos != 0` and the prior round's weights naturally drifted by current prices and `Budget.NAV` to `(preWY, preWX)` satisfy `|idealW_Y - preWY| + |idealW_X - preWX| < DriftBand`, `(preWY, preWX)` is kept to avoid micro-rebalance churn (reverting buffered pairs that grew if total gross would exceed `1`); `pairStats.Turnover` measures active turnover against `(preWY, preWX)` (0 on buffered rounds).
- When the same SID appears in several pairs the weights **accumulate**, nets can offset, and zero weights are deleted. `pos=+1` buys Y and sells X; X notional = |β| × Y notional (elasticity hedge under the log model).

- **Spot-Perp Cash-and-Carry (`spot` + `linear` mixed universe)**: declaring a spot market (`type: spot`) and a linear perpetual market (`type: linear, kind: perp`) separately under root `markets` lets `pairs` mix spot `BTC/USDT` and linear perpetual `BTC/USDT:USDT` on the same venue (write `label@symbol` when a name is ambiguous). Spot legs reject negative target weights/quantities (no naked shorting) and accrue 0 perpetual funding under `funding_policy: storage`, `required-stream`, or constant `funding_apr` (only `linear` perpetual legs settle funding). With `Pair{Y: "BTC/USDT:USDT", X: "BTC/USDT"}` (β>0), shorting the spread (`pos=-1`) goes Short Perp Y + Long Spot X; set `BandConfig{ShortOnly: true}` or `PairsSpec{LongOnlySpot: true}` (diagnostic `pair-spot-short-blocked`) to prevent reverse entries from shorting the spot leg.
- **Positive-β entry guard**: `Beta <= 0` entries (both legs same direction, unhedged) are rejected by default; set `AllowNegativeBeta: true` only when negative slopes are intended.
- **Exit signal / frozen hedge consistency**: by default (`!DynamicExitZ`), holding-period exit/stop z is evaluated on the entry-frozen β over the current window (`EvalWithBeta`, `ddof=1`), preventing rolling β drift from triggering false mean-reversion exits; set `DynamicExitZ: true` to use refit OLS `point.Z`.
- **Window** = the most recent N **usable observations**, not calendar bars; a bar with an invalid leg does not enter the window, so the covered time stretches.
- **Full/Patch**: the target is a NAV fraction; under Full, SIDs not in the target are treated as 0. Closed pairs are removed from the target, so **`portfolio.mode: patch` must not be set** (Patch only changes SIDs inside the target; unlisted positions are never closed); default is full.
- **nil target vs empty target**: nil (f) = no new target this round; the engine does not replace the pending target, the Weights ledger count is unchanged (prior holdings carry on), `Result.Skipped++`, and evaluation weights are not updated; an already-submitted unfilled target still executes within its window or expires. A non-nil empty map (all pairs closed) = under Full, everything is zeroed, and it executes without needing a quote. The warm-up period (window not full) is nil; once ready, having no positions yields an empty target.
- If a leg's entire kline is missing: Weights backtests handle it with the per-pair PIT (next bullet: the leg is dropped, its pair closed and paused); on paths without PIT (Events/Trade) there is no decision callback that round (`pair-input-missing` corresponds to an invalid value / price<=0).
- PIT in Weights backtests is decided per pair: when a leg has no data at the decision grid (delisting, not yet listed, gap) that leg is dropped from the universe, the pair holding it is closed and paused (diagnostic `pair-closed-missing-leg`), and the other pairs keep trading; once both legs are back the pair can reopen. It applies to the static pool with identical five pools as well; periods in which every pair is paused count in `Result.PausedPeriods`, not in `Incomplete`. `pit_delist_penalty_bps` is the delist penalty of the closed leg (0 = default 100, < 0 off).

### 2.5 YAML

Write only `name` and parameters; root config (`data.pit_policy`, `execution.funding_policy`, `execution.mode`, `prices`, etc.) follows the common doc.

```yaml
pairs: ['ETH/USDT:USDT', 'BTC/USDT:USDT']
run_policy:
  - name: eth-btc
    id: pair1
    engine: factor
    run_timeframes: [1h]
    params: {window: 120, entry: 2, exit: 0.5, stop: 4, maxHold: 0, gross: 0}
```

- `params` keys are the keys build reads; unknown keys error only if build calls `Unused()`; changing any parameter creates a new strategy identity (manifest hash).
- The loader writes `params.window` into `Factor.Window` and `params.k` into `portfolio.K` (not used by pairs); the pairs window is determined by `PairsSpec.Window`, which should match `window`. `swapPerBars`/`holdBars` are rejected by the loader in factor strategies (`maxHold` is allowed).
- For pairs, the `research` command outputs only the `logp` panel and label diagnostics; performance comes from `backtest --mode weights|events`. A Weights backtest's `Result.Pairs` gives each pair's own result (Episodes: entry/exit time, Dir, EntryZ/ExitZ, frozen Beta, Bars, Reason=exit|stop|maxhold|leg_missing|end, PnL; totals PnL, Trades, WinRate, InMarketBars, PausedBars, AvgHoldBars, LastBeta, Turnover; Episodes are capped at 400 in total, shared equally by the pairs (at least 10 per pair); see EpisodeCount for the real count). Per-pair PnL is an approximate attribution using each pair's own target weights and decision-time prices (before costs; Turnover is the cost proxy); reconcile with `PairsGrossPnL`, `PairsNAVReturn`, `PairsResidual` (residual ≈ costs + execution approximation). `Result.Attribution` adds long/short leg PnL, exposure, costs and `TopSymbols` (single-instrument contribution share).

### 2.6 Price Stream, Fill Timing and Costs (Weights)

**Default price stream**: with Weights, no `prices` written and no expression = decision-timeframe K-line close (Events store replay defaults to `kline 1m close`; when the archive has a tick stream the default is `{tick,event,price}`).

**Observable timing**: a target executes only at a quote with `AtMS > DecisionTime`, `AtMS >= DecisionTime+latency_ms`, `AvailableAt <= now`, and within `expiry_ms` (default 60000). Hence **1h decision + default 1h close price stream + default expiry**: the next quote is 1h later, every non-empty target expires, and there are zero fills (measured: no positions in the ledger, fees 0). Fix: configure `prices: {source: tick, timeframe: event, field: price}` or `kline/1m/close` (measured: the tick stream fills 1ms after the decision). Merely raising `expiry_ms` so it fills at the next K-line is untested, and the fill price would be the next close.

**The Weights ledger charges for drift**: each time the ledger executes a target it recomputes quantity as `qty = w × spec.Budget.NAV / price` (NAV = ledger NAV at decision time, compounding with PnL), and charges `fee_rate`+`slippage_rate` on the difference from existing quantity. With `DriftBand == 0`, pairs output constant target weights every decision round, so **price drift during the holding period is rebalanced back to target weights every round and charged**; setting `DriftBand > 0` emits naturally drifted weights while inside the band to avoid unnecessary friction cost. Gross is a fraction of current NAV, not initial NAV. `research.Evaluate`'s `Costs = CostRate × Σ|w−w_prev|` counts only weight differences and excludes drift, a different basis from the ledger (`Result.Book` is the ledger basis). Whether the Events path also generates drift-rebalance fills is untested.

### 2.7 Custom Paths (external static β)

Online two-leg models are supported via `RegisterPairs` / `RegisterRollingPairs` (`SpreadModel`), 2..12 leg cointegrated baskets via `RegisterBaskets` (2.9), and cross-sectional PCA / benchmark-residual OU `s-score` portfolios via `RegisterResidualStatArb` (2.10); use the low-level interfaces only when injecting a custom state machine or offline static parameters:
1. `runner.RegisterDefinition(name, func(c runner.Config) (*fcore.Plan, research.ComboSpec, error))`: `fcore.New().Add(name, node).Compile()` compiles log-price nodes (`fcore.Field("kline", field, c.Factor.TimeFrame)` + `fcore.Custom(version, inputs, fn)`, same form as `pairs-log-v1`), combined as `research.ComboSpec{Method: research.Equal, Columns: [...]}`.
2. `runner.RegisterPortfolioFactory(name, func(c runner.Config) (runner.PortfolioBuilder, error), validator)`: the name must contain `-v`; the validator does pure parameter checks only and does not construct state.
3. Builder: `func(frame fcore.Frame, universe fcore.Universe, spec fportfolio.PortfolioSpec, def research.PortfolioDefinition) (*fportfolio.TargetPortfolio, []fportfolio.Diagnostic, error)`; output `fportfolio.NewTargetPortfolio(spec, weights)`, using the incoming `spec`.
4. YAML: `portfolio: {builder: <name>-v1}` (explicit value takes precedence).

**Script `EntryFilter` (slot `entry_filter`)**: `fstatarb.RegisterScriptPairs(runner.Default(), base, ref, opts, build)` / `RegisterScriptRollingPairs(...)` register the same `build` as `<base>-js-<identity12>` and install the script `allow(ctx)->bool` as `EntryFilter` (a native `EntryFilter` set by `build` runs first; both must allow); put the returned name in YAML `definition`. A new script version, `Params` or `OnError` yields a new name (new hash; older positions restore under the old name). Keys of `meta.params` count as read, so no typo warning. Called only when a flat pair would open; exits and stops are never affected. Pure: no capabilities, clock = `DecisionTime`, seed derived from identity + decision time + pair. `ctx` fields: `decisionTime/y/x/proposedSide/z/beta/halfLife/rollingCorr/hurst/spreadRSI/copulaProbYGivenX/copulaProbXGivenY/featuresY/featuresX`, NaN/Inf exported as `null`. A script error, timeout, panic, side effect or non-boolean return denies this entry by default (`OnError: "deny"`; `"allow"` must be explicit) and is recorded in `audit.Snapshot()` events (last 64: decision time, pair, reason, action). Script exits and script scalar factors are not supported.

A stateful builder may be called only once per decision round (repeats would advance the filter state again), and state must be private to each run.

### 2.8 Rolling Pair Reselection Strategy: `fstatarb.RegisterRollingPairs`

Screens candidate pairs directly from the run's universe (YAML `pairs`, without hardcoding symbol literals in Go code) on a periodic "formation + trading" schedule without lookahead. Occupies definition name `<name>` and portfolio factory `<name>-rolling-pairs-v1`.

```go
func RegisterRollingPairs(rg *runner.Registry, name string, build func(*runner.Params) (RollingPairsSpec, error)) error
type RollingPairsSpec struct {
    Candidates        []string              // optional subset; empty defaults to all symbols in Universe.Investable
    Field             string                // kline field, default "close"
    FormationBars     int                   // formation lookback (decision bars), >= 20
    ReselectBars      int                   // trading period between reselections (decision bars), >= 1
    PairCount         int                   // max selected pairs per period, default 5 (>0)
    MaxPerSymbol      int                   // max appearances of one symbol per period, default 2 (>0)
    SelectionMethod   string                // ""/"cointegration" (default) or "distance" (Gatev minimum SSD)
    MinCoverage       float64               // minimum aligned valid bar fraction in formation window, default 0.9, in (0,1]
    MinCorr           float64               // minimum log-return Pearson correlation [0,1]; default 0.5 for cointegration, >0 when 0 for distance
    MaxADF            float64               // max residual ADF t-statistic (<0) for cointegration; 0 defaults to -2.86
    ADFLags           int                   // EngleGranger residual ADF lag count (>=0, FormationBars >= ADFLags+6)
    MinHalfLife       float64               // FitOU DiscreteHalfLife floor (>=0, in bars)
    MaxHalfLife       float64               // FitOU DiscreteHalfLife ceiling; 0 defaults to float64(FormationBars)
    Window            int                   // online RollingSpread window; 0 defaults to FormationBars (>=3)
    Band              stat.BandConfig // entry/exit/stop/max-hold thresholds (2.3)
    Gross             float64               // gross notional per pair slot; 0 defaults to 1/PairCount, Gross*PairCount <= 1
    MinBeta           float64               // formation and online entry β floor (>=0)
    AllowNegativeBeta bool                  // default false (requires β > max(0, MinBeta))
    DynamicExitZ      bool                  // default false (holding exit z uses frozen β via EvalWithBeta)
    DriftBand         float64               // holding-period L1 weight drift buffer (>=0)
    WeightMode         string                                      // ""/"equal" or "inverse_vol"
    MaxPairGross       float64                                     // per-pair cap [0,1] under inverse_vol; 0 defaults to min(TotalGross, 2*Gross)
    SpreadModel        string                                      // ""/"log_ols" (default), "raw_ols", "tls", "kalman", "ratio", "return_diff", "copula"
    Copula             stat.CopulaConfig                     // copula config when SpreadModel=="copula"
    KalmanDelta        float64                                     // state-transition noise ratio in (0,1) for "kalman"; 0 defaults to 1e-4
    KalmanVe           float64                                     // observation noise variance (>0) for "kalman"; 0 defaults to 1e-3
    DynamicHedge       bool                                        // true updates open notional hedge ratios online
    OnlineHalfLifeGate bool                                        // true enforces FitOU DiscreteHalfLife in [MinHalfLife, MaxHalfLife] before online entry
    MinRollingCorr     float64                                     // online entry 1-bar log-return correlation floor [0,1]
    CorrWindow         int                                         // online correlation window (>=4, 0 defaults to Window)
    MinHurst, MaxHurst float64                                     // online spread window Hurst bounds [0,1]
    SpreadRSIPeriod    int                                         // online spread window Wilder RSI period
    SpreadRSIUpper     float64                                     // spread RSI upper threshold (default 70 when Period>0)
    SpreadRSILower     float64                                     // spread RSI lower threshold (default 30 when Period>0)
    ExtraFeatures      func(FactorContext) map[string]*fcore.Node // optional per-leg custom factor DAG feature columns
    FeatureExprs       map[string]string                           // optional per-leg expression feature columns
    EntryFilter        func(PairFilterContext) bool                // optional online entry hook
    HandoffMode        string                                      // ""/"graceful" (default exit-only handoff) or "immediate"
}
```

- **Strict PIT Screening and Determinism**: Reselection at decision bar `t` reads only the trailing `FormationBars` closed observations `<= t` across symbols currently `Tradable` and valid at `t`; ties are broken deterministically by `(score, Y symbol, X symbol, SID)` ascending for bit-identical repeated runs.
  - `"cointegration"`: after passing coverage and log-return correlation filters, runs bidirectional `EngleGranger(..., intercept=true, ADFLags)` and `FitOU(Residuals)`, keeping directions that pass the β guard, `TStatistic <= MaxADF`, and `DiscreteHalfLife ∈ [MinHalfLife, MaxHalfLife]` (picking the more negative `TStatistic` when both pass), then greedily selects up to `PairCount` pairs ascending by `TStatistic` subject to `MaxPerSymbol`.
  - `"distance"`: among coverage-passing, positively correlated pairs, normalizes each leg's first jointly valid formation price to `1.0` and greedily selects pairs with minimum coverage-scaled sum of squared deviations (choosing the valid OLS slope direction with smaller `|β-1|`).
- **Online Pre-warming and Handoff (`HandoffMode`)**:
  - Returns `nil` (`pairs-not-ready`) before `FormationBars` decisions accumulate; newly selected pairs pre-warm `RollingSpread` from prior visible observations `< t` so trading is active immediately; re-elected pairs keep their live `RollingSpread`, `BandTrader`, frozen `β`, and position. When 0 pairs pass selection, emits diagnostic `rolling-pairs-empty-selection` (and an explicit empty `map[int32]float64{}` when no retiring position remains).
  - `"graceful"` (default): unselected open pairs move into an exit-only pool (tracking frozen `β` and `BandTrader` until `exit`/`stop`/`maxhold`, never re-entering) and reserve slots while newly selected pairs fill remaining slots in rank order (blocking reversed counterparts until exit completes), keeping open pairs `<= PairCount` and total gross strictly `<= 1` at every bar.
  - `"immediate"`: closes unselected open pairs immediately at the reselection bar (`PairEpisode.Reason = "reselect"`), freeing all slots at once.
- **PIT Missing Data and Reporting**: Weights backtests use `pitReduceUniverse`—an instrument delisting or missing data mid-run is dropped from that round's universe, any open pair containing it closes immediately (`leg_missing`), and it is excluded from candidate screening while remaining pairs keep trading without skipping the round; `Candidates` in `UnavailableSymbols` are skipped gracefully. `Result.Pairs` aggregates `Trades`, `Wins`, `Episodes`, `PnL`, and `Turnover` per distinct selected `Pair{Y, X}`, reconciling with `PairsGrossPnL`/`PairsNAVReturn`/`PairsResidual`.

Example (YAML `pairs` defines the candidate universe; zero hardcoded symbols in Go):

```go
fstatarb.RegisterRollingPairs(runner.Default(), "rolling-coint", func(p *runner.Params) (fstatarb.RollingPairsSpec, error) {
    return fstatarb.RollingPairsSpec{
        FormationBars: p.Int("formation", 240),
        ReselectBars:  p.Int("reselect", 120),
        PairCount:     p.Int("pairCount", 5),
        MaxPerSymbol:  p.Int("maxPerSymbol", 2),
        Window:        p.Int("window", 120),
        DriftBand:     p.Float("driftBand", 0.02),
        WeightMode:    "inverse_vol",
        Band: stat.BandConfig{
            Entry: p.Float("entry", 2.0), Exit: p.Float("exit", 0.5),
            Stop: p.Float("stop", 4.0), MaxHold: p.Int("maxHold", 60),
        },
    }, p.Err()
})
```

### 2.9 Multi-Leg Cointegrated Basket Strategy: `fstatarb.RegisterBaskets`

Declaratively trades 2..12 leg cointegrated baskets under definition `<name>` and bound portfolio factory `<name>-baskets-v1` (`BuildBasketsRegistration` constructs a pure `Registration` without mutating the global registry).

```go
type Registration struct {   // runner.Registration; the builder types below are `runner.*`
    Name, BuilderName string
    Definition        DefinitionBuilder
    Factory           PortfolioFactory
    Validator         PortfolioValidator
    Schema            defs.Schema   // optional declaration of `params.<name>`; Install registers the definition at version "1"
}
func (r Registration) Register() error   // installs into `runner.Default()`

type BasketDef struct {
    Name    string
    Symbols []string  // 2..12 distinct non-empty symbols
    Weights []float64 // explicit weights for WeightMethod "fixed" (normalized so sum_i |w_i| == 1)
}
type BasketsSpec struct {
    Baskets              []BasketDef
    Field                string                // kline field, default "close"
    Window               int                   // rolling window in bars (>= d*(DifferenceLags+1)+3 for johansen)
    WeightMethod         string                // "" ("fixed" when Weights non-empty else "johansen"), "fixed", "johansen", "multivariate_ols"
    UseRawPrice          bool                  // true fits on raw prices and converts coefficients to dollar weights via beta_i*price_i
    DifferenceLags       int                   // Johansen VECM difference lags (>=0, default 0)
    RequireCointegration bool                  // true gates "johansen" entries via IsCointegrated(spec, Confidence)
    Confidence           float64               // Johansen significance confidence {0.90, 0.95, 0.99}; 0 defaults to 0.95
    MinHalfLife          float64               // optional entry FitOU DiscreteHalfLife floor (>=0)
    MaxHalfLife          float64               // optional entry FitOU DiscreteHalfLife ceiling (>=0, 0 disables)
    Band                 stat.BandConfig // supports "reversion" and "momentum"
    MaxHoldBars          int                   // sets Band.MaxHold when Band.MaxHold == 0 (>=0)
    DynamicWeights       bool                  // default false (freeze entry weights and evaluate exit z on frozen combination); true updates dynamically
    DriftBand            float64               // per-basket holding L1 weight drift buffer (>=0)
    WeightMode           string                // ""/"equal" or "inverse_vol" (water-filling by 1/unitScaleStd)
    GrossPerBasket       float64               // notional per open basket; 0 defaults to MaxGross/len(Baskets)
    MaxGross             float64               // aggregate gross cap in (0,1]; 0 defaults to 1.0
}
func BuildBasketsRegistration(name string, spec BasketsSpec) (runner.Registration, error)
func BuildBasketsParamsRegistration(name string, build func(*runner.Params) (BasketsSpec, error)) (runner.Registration, error)
func RegisterBaskets(rg *runner.Registry, name string, spec BasketsSpec) error
func RegisterBasketsParams(rg *runner.Registry, name string, build func(*runner.Params) (BasketsSpec, error)) error
```

- `"johansen"` uses `CointegratingVectors[0]` sign-stabilized so its first non-zero loading `beta[0] > 0`; `"multivariate_ols"` regresses centered leg `0` on centered legs `1..k-1` via `risk.LeastSquares` (with tiny ridge fallback when collinear) giving `[+1, -b_1, ..., -b_{k-1}]`.
- Per-basket multi-leg returns and turnover report into `Result.Pairs` and reconcile with `PairsGrossPnL` / `PairsNAVReturn` / `PairsResidual`; missing legs mid-run close immediately with `leg_missing`, while `UnavailableSymbols` skip gracefully.

### 2.10 Cross-Sectional PCA / Benchmark-Residual `s-score` Strategy: `fstatarb.RegisterResidualStatArb`

Implements Avellaneda & Lee (2010) cross-sectional residual mean-reversion over the point-in-time `Universe.Investable` with dollar-neutral and factor-beta-neutral portfolio construction under definition `<name>` and factory `<name>-residual-statarb-v1`.

```go
type ResidualStatArbSpec struct {
    Field             string   // kline field, default "close"
    FactorModel       string   // ""/"pca" (default) or "benchmarks"
    Benchmarks        []string // explicit benchmark symbols (1..16, e.g. BTC/ETH) for FactorModel "benchmarks"
    NumFactors        int      // principal components under "pca"; 0 defaults to 3
    Window            int      // rolling 1-bar simple return regression window (>= max(6, factors+3); needs Window+1 prices)
    OUWindow          int      // trailing cumulative residual FitOU window; 0 defaults to Window, in [4, Window]
    MinHalfLife       float64  // FitOU DiscreteHalfLife floor on entry (>=0)
    MaxHalfLife       float64  // FitOU DiscreteHalfLife ceiling on entry (>=0, 0 disables)
    EntryS            float64  // enter long (+1) at s_i <= -EntryS, short (-1) at s_i >= +EntryS; 0 defaults to 1.25
    ExitLongS         float64  // exit long at s_i >= -ExitLongS; 0 defaults to min(0.50, 0.5*EntryS)
    ExitShortS        float64  // exit short at s_i <= +ExitShortS; 0 defaults to min(0.50, 0.5*EntryS)
    StopS             float64  // stop-out at |s_i| >= StopS (0 disables, > EntryS when set)
    MaxHoldBars       int      // max holding bars (0 disables)
    WeightMode        string   // ""/"equal" (±1 desires) or "inverse_vol"/"inverse_sigma" (±1/sigma_eq desires)
    TargetGross       float64  // target gross exposure in (0,1]; 0 defaults to 1.0
    MaxWeightPerAsset float64  // per-asset |w_i| cap in [0,1] (alternating projection preserves neutrality; 0 disables)
    DriftBand         float64  // portfolio L1 weight drift buffer when active positions are unchanged (>=0)
}
func BuildResidualStatArbRegistration(name string, spec ResidualStatArbSpec) (runner.Registration, error)
func BuildResidualStatArbParamsRegistration(name string, build func(*runner.Params) (ResidualStatArbSpec, error)) (runner.Registration, error)
func RegisterResidualStatArb(rg *runner.Registry, name string, spec ResidualStatArbSpec) error
func RegisterResidualStatArbParams(rg *runner.Registry, name string, build func(*runner.Params) (ResidualStatArbSpec, error)) error
```

- **Signal Generation**: `"pca"` fits standardized `stat.FitPCA` to form eigenportfolio returns and regresses each coin's returns via `risk.LeastSquares`; `"benchmarks"` regresses each coin's returns on benchmark returns. Cumulative residuals `X_i` over `OUWindow` are fit with `stat.FitOU` (`sigma_eq = InnovationStd / sqrt(1 - (1+Slope)^2)`) and cross-sectionally centered to form `s_i = (X_{i,last} - m_eq_centered) / sigma_eq`.
- **Dual-Neutral Projection and PIT**: `stat.FactorNeutralWeights` (expanding with `Benchmarks` or passive tradable universe hedges when the active set has fewer degrees of freedom than `1 + K`) enforces `|Σ w_i| < 1e-9` (dollar neutrality) and `|B^T w| < 1e-9` (factor-beta neutrality); assets leaving `Investable` or missing prices are immediately exited while keeping remaining weights neutral.

## 3. Numerical API (`factor/stat`, `lab/chan`, `pkg/stats/risk`)

> Production kernel: `factor/stat` (pairs, Johansen, Copula, PCA, random forest); covariance/allocators: `pkg/stats/risk`. Research-only AFML/Chan/option/microstructure functions listed below live in `lab/afml` and `lab/chan` and are not importable by production packages.

Conventions: observations in ascending time order; matrix rows = observations, columns = variables, with column order identical for fitting and prediction. Non-finite input, non-identifiable models, dimension mismatch, and exceeding budget all return an error.

### 3.1 Regression, Spread Models and Stationarity

```go
func MeanStd(values []float64, ddof int) (mean, std float64, err error)   // errors if len<=ddof; constant sample gives std=0
type Regression struct { Intercept float64; Beta []float64; Residuals []float64; Rank int }
func Regress(y []float64, exposures [][]float64, intercept bool) (Regression, error)  // errors on rank deficiency / too few samples

type OU struct {
    Intercept, Slope, Equilibrium, InnovationStd float64
    LinearHalfLife, DiscreteHalfLife             float64  // linear -ln2/b; discrete -ln2/ln(1+b)
}
func FitOU(values []float64) (OU, error)  // Δx = a + b·x_{t-1}; len>=4; requires -1<b<0 else error; Equilibrium=-a/b; InnovationStd uses ddof=2

type ADFSpec struct { Lags int; Intercept, Trend bool }
type ADFResult struct { DeltaCoefficient, StandardError, TStatistic float64; Samples, DegreesOfFreedom int }
func AugmentedDickeyFuller(values []float64, spec ADFSpec) (ADFResult, error)   // len >= Lags+4
func EngleGranger(y []float64, x [][]float64, intercept bool, lags int) (Regression, ADFResult, error)

type JohansenSpec struct { DifferenceLags int; Intercept, Trend bool }  // Trend requires Intercept; lags 0..128
type JohansenResult struct {
    Eigenvalues, Trace, MaximumEigenvalue []float64   // eigenvalues descending; Trace[r] tests H0: rank<=r
    CointegratingVectors, AdjustmentVectors [][]float64 // [component][asset]; beta'S_kk beta=I; the largest first loading is positive
    Samples, NuisanceRank int
}
func Johansen(levels [][]float64, spec JohansenSpec) (JohansenResult, error)   // 2<=assets<=64
func JohansenTraceCriticalValues(d int, spec JohansenSpec, confidence float64) ([]float64, error)
func JohansenMaxEigCriticalValues(d int, spec JohansenSpec, confidence float64) ([]float64, error)
func (j JohansenResult) TraceRank(criticalValues []float64) (int, error)       // length must equal len(Trace) (= number of assets), values>0; sequential rejection, stops at the first non-rejection
func (j JohansenResult) MaxEigRank(criticalValues []float64) (int, error)
func (j JohansenResult) CointegrationRank(spec JohansenSpec, confidence float64) (int, error)
func (j JohansenResult) IsCointegrated(spec JohansenSpec, confidence float64) (bool, error)
```

- **Critical values (the code is authoritative)**: `AugmentedDickeyFuller`/`EngleGranger` return only `TStatistic` (no built-in ADF table or p-value); Johansen provides asymptotic Osterwald-Lenum / MacKinnon-Haug-Michelis critical values for the three valid `JohansenSpec{Intercept, Trend}` deterministic cases and `confidence ∈ {0.90, 0.95, 0.99}` (exact tables for `m = d - r ≤ 12` and quadratic Brownian-moment extrapolation for `13..64`) via `JohansenTraceCriticalValues`, `JohansenMaxEigCriticalValues`, `CointegrationRank`, and `IsCointegrated`.
- **EngleGranger**: after `Regress(y,x,intercept)`, runs `ADFSpec{Lags: lags}` on the residual (**residual test has no intercept, no trend**). The more negative the statistic, the more it favors rejecting "no cointegration"; it must be compared with Engle–Granger/MacKinnon critical values matching the deterministic terms/number of regressors. External reference (**not provided by the code**): MacKinnon asymptotic values, N=2 with constant approx. 1%:-3.90, 5%:-3.34, 10%:-3.04; with trend, more regressors, or finite samples they differ, so use response surfaces or simulate your own.
- **FitOU**: when counting in bars use `DiscreteHalfLife`.
- **Johansen** eigenvectors must be normalized by one leg before deriving leg weights; `TraceRank` critical values must correspond to the same lags, deterministic terms, and significance level.

### 3.2 Online Rolling Spread and Unified Spread Estimator (used by `RegisterPairs` / `RegisterRollingPairs`)

```go
type SpreadPoint struct {
    Alpha, Beta float64   // current-window fit: y = alpha + beta*x
    Residual    float64   // current residual (or Kalman pre-update innovation)
    Std         float64   // residual scale (OLS/TLS ddof=2; ratio/return_diff ddof=1; kalman sqrt(Variance))
    Z           float64   // Residual / Std
}
func NewRollingSpread(window int) (*RollingSpread, error)                       // window >= 3
func (r *RollingSpread) Window() int
func (r *RollingSpread) Observe(x, y float64) (SpreadPoint, bool)               // x is the X leg, y the Y leg
func (r *RollingSpread) EvalWithBeta(x, y, frozenBeta float64) (float64, bool)  // fixed-slope window residual z (ddof=1), read-only

type SpreadModelConfig struct {
    Model       string       // ""/"log_ols", "raw_ols", "tls", "kalman", "ratio", "return_diff", "copula"
    Window      int          // >= 3
    KalmanDelta float64      // (0,1), 0 defaults to 1e-4
    KalmanVe    float64      // >0, 0 defaults to 1e-3
    Copula      CopulaConfig // config when Model=="copula"
}
type SpreadEstimate struct {
    SpreadPoint
    NotionalBeta      float64 // dollar-notional hedge ratio (Beta*(priceX/priceY) for raw_ols; 1.0 for ratio/return_diff)
    ScaleStd          float64 // dimensionless spread volatility for cross-pair "inverse_vol" sizing
    CopulaProbYGivenX float64 // P(U<=u | V=v) when Model=="copula" (NaN otherwise)
    CopulaProbXGivenY float64 // P(V<=v | U=u) when Model=="copula" (NaN otherwise)
    CopulaTau         float64 // rolling Kendall τ when Model=="copula" (NaN otherwise)
    CopulaFamily      string  // active copula family when Model=="copula"
}
func NewSpreadEstimator(cfg SpreadModelConfig) (*SpreadEstimator, error)
func (e *SpreadEstimator) ObserveLog(lx, ly float64) (SpreadEstimate, bool)
func (e *SpreadEstimator) EvalFrozenZ(lx, ly, frozenModelBeta float64) (float64, bool)
func (e *SpreadEstimator) WindowSeries(dst []float64) ([]float64, bool)

type CopulaFamily string // "auto", "empirical", "gaussian", "clayton", "gumbel", "frank"
type CopulaConfig struct {
    Family    CopulaFamily // ""/"auto" (default), "empirical", "gaussian", "clayton", "gumbel", "frank"
    LowerProb float64      // long-spread entry threshold in (0,0.5), 0 defaults to 0.05
    UpperProb float64      // short-spread entry threshold in (0.5,1), 0 defaults to 0.95 (or 1-LowerProb)
    ExitBand  float64      // half-band around 0.5 in [0,0.5), 0 exits upon crossing 0.5
    StopProb  float64      // optional extreme tail stop probability in (0, min(LowerProb, 1-UpperProb)), 0 disables
}
func NewRollingCopula(window int, family CopulaFamily) (*RollingCopula, error)
func (r *RollingCopula) Observe(x, y float64) (CopulaPoint, bool)
func CopulaConditionalCDF(family CopulaFamily, param, u, v float64) (probUGivenV, probVGivenU float64, err error)
func EmpiricalCopulaConditionalCDF(uSample, vSample []float64, u, v float64) (probUGivenV, probVGivenU float64, err error)
func HurstExponent(values []float64) (float64, error)         // len >= 8, multi-lag variance-scaling Hurst in [0,1]
func WilderRSI(values []float64, period int) (float64, error) // period >= 2, len >= period+1, returns [0,100]
```

`Observe` returns `ok=false`: window not full, non-finite input (sample skipped), x window variance<=1e-12, residual std<=1e-12; each call runs a full OLS on the current window, and under log prices β is an elasticity. `EvalWithBeta` computes the z-score of `y - frozenBeta*x` against the window's `r_i = y_i - frozenBeta*x_i` sample mean and std (`ddof=1`, `ok=false` when window not full, non-finite input, or `std<=1e-12`) without mutating the ring buffer.

### 3.3 Kalman Filter (random-walk β and intercept)

`KalmanPair`/`KalmanObservation` live in `factor/stat`; `KalmanLikelihood`, `KalmanFitSpec`, `KalmanNoiseFit`, `FitKalmanNoise` live in `lab/chan` (research only; `KalmanLikelihood` takes a `stat.KalmanPair` as `initial`).

```go
type KalmanPair struct {
    Beta                                 [2]float64     // [slope, intercept]
    Covariance                           [2][2]float64  // must be PSD
    ProcessVariance, ObservationVariance float64        // ProcessVariance>=0 acts as a diagonal Q on both slope and intercept; ObservationVariance>0
    ProcessCovariance                    [2][2]float64  // used when non-zero; mutually exclusive with non-zero ProcessVariance
}
type KalmanObservation struct {
    Prediction, Error, Variance float64  // pre-update prediction, innovation, innovation variance S
    PriorBeta, PosteriorBeta    [2]float64
}
func (k *KalmanPair) Observe(x, y float64) (KalmanObservation, error)       // mutates state; call in time order
func KalmanLikelihood(x, y []float64, initial KalmanPair) (float64, error)  // negative log-likelihood
type KalmanFitSpec struct {
    Initial                       KalmanPair
    MaxEvaluations, MaxIterations int             // default 4000 / 2000
    Runtime                       time.Duration   // default 30s
    DiagonalProcessNoise          bool
}
type KalmanNoiseFit struct {
    Initial                                              KalmanPair  // fitted Q (written to ProcessCovariance, ProcessVariance=0) and R
    InitialNegativeLogLikelihood, NegativeLogLikelihood  float64
    Evaluations                                          int
    Status                                               string
    Converged                                            bool
}
func FitKalmanNoise(ctx context.Context, x, y []float64, spec KalmanFitSpec) (KalmanNoiseFit, error)
```

- `Observe`: random-walk state, observation `y = β·x + intercept`; the standardized residual `Error/sqrt(Variance)` can replace the rolling z fed to `BandTrader`.
- `FitKalmanNoise`: `len>=8`, Nelder–Mead maximizes the likelihood, initial state fixed; initial Q must be positive definite (diagonal when `DiagonalProcessNoise`), `ObservationVariance>0`. Budget exhaustion or cancellation returns an error; `Converged` requires no early termination and a final negative log-likelihood no higher than the initial one (tolerance 1e-8).

### 3.4 Local Level, EMA and AR

Everything in this section lives in `lab/chan` (research only).

```go
type LocalLevel struct{ Mean, Variance, ProcessVariance, ObservationVariance float64 }  // ObservationVariance>0
type LevelObservation struct{ Prediction, PredictionVariance, Innovation, Gain float64 }
func (k *LocalLevel) Observe(value float64) (LevelObservation, error)
type LocalLevelFitSpec struct { Initial LocalLevel; MaxEvaluations, MaxIterations int; Runtime time.Duration }  // default 3000 / 2000 / 15s
type LocalLevelFit struct { Initial LocalLevel; NegativeLogLikelihood, InitialNegativeLogLikelihood float64; Evaluations int }
func FitLocalLevel(y []float64, s LocalLevelFitSpec) (LocalLevelFit, error)   // >=8 observations, initial Q>0
func LocalLevelEffectiveEMA(q, r float64) (gain, period float64, err error)   // steady-state gain 2/(1+sqrt(1+4r/q)), period=2/gain-1
func LocalLevelForEMA(mean, period, r float64) (LocalLevel, error)            // period>1; sets Q/R=4/(N²-1), uses the exact EMA gain each step
type ARModel struct{ Intercept float64; Coefficients []float64 }             // lag1 first
func FitAR(values []float64, lags int) (ARModel, error)                     // conditional OLS (not ARMA MLE); len>=2*lags+2
func (m ARModel) Forecast(history []float64) (float64, error)
```

The steady-state EMA gain is only an asymptotic result.

### 3.5 Vidyamurthy Filter, Lag Selection and Fill Verification

Everything in this section lives in `lab/chan` (research only).

```go
type SpreadObservation struct{ Prediction, PredictionVariance, Filtered, Variance, SlopeWeight float64 }
func NewLaggedSpreadFilter(lag int, processVariance, initialVariance, initialValue float64) (*LaggedSpreadFilter, error)       // lag 1..64; processVariance>=0; initialVariance>0
func NewSourceLaggedSpreadFilter(lag int, processVariance, initialVariance, initialValue float64) (*LaggedSpreadFilter, error) // lag>=3 uses the source book's uncorrelated approximation
func (k *LaggedSpreadFilter) Observe(value, observationVariance float64) (SpreadObservation, error)                           // observationVariance>0
func SelectSpreadLag(values, observationVariances []float64, candidates []int, processVariance, initialVariance float64) (lag int, score float64, filter *LaggedSpreadFilter, err error)
func SelectSourceSpreadLag(values, observationVariances []float64, candidates []int, processVariance, initialVariance float64) (int, float64, *LaggedSpreadFilter, error)  // uses the Source constructor, otherwise the same as above

type PairedFill struct{ Price, Quantity float64 }                  // both must be >0
type PairedExecution struct {
    Pairs []FillPair                                               // FillPair{BidderIndex, TargetIndex int; TargetQuantity float64}
    MatchedTarget, BidderEquivalent, TargetTotal, AverageSpread float64
    AverageSatisfies, FullyPaired bool
}
func PairExecutions(bidder, target []PairedFill, ratio, cash, limit float64, putOn bool) (PairedExecution, error)
func CompareCommonFactors(a, b []float64, covariance [][]float64) (CommonFactorPair, error)
func InterpolateMonotoneTail(counts []float64) ([]float64, error)   // non-increasing, non-negative; linear interpolation between change points to remove plateaus
```

- `SelectSpreadLag`: `len(values)>=2`; starts from `values[0]` as the initial value and accumulates SSE (measurement error² + prediction error²) from the 2nd observation; candidate order decides ties; the returned filter can keep being used online.
- `PairExecutions` is a **post-fill verifier** (it places no orders and does not guarantee simultaneous fills): `ratio>0`; bidder price×ratio and quantity÷ratio are converted to target units; put-on requires `ratio*bidder+cash-target >= limit`, unwind requires `<= limit`; `AverageSpread` is the weighted-average spread; pairing saturates by "ask ascending, bid descending". Each side ≤10000 fills, product ≤1e6.
- `CompareCommonFactors` (Vidyamurthy ch6): `a`, `b` are the two assets' exposure vectors to n common factors, `covariance` is the **n×n factor covariance matrix** (n=len(a)=len(b), must be symmetric positive semi-definite; **not the asset covariance, and excludes specific variance**). Returns `CommonFactorPair{Correlation, AbsoluteCorrelation, GammaAB, GammaBA, ResidualVarianceAB, ResidualVarianceBA}`: aa=a'Σa, ab=a'Σb, bb=b'Σb; `Correlation=ab/√(aa·bb)`; `GammaAB=ab/bb` (B hedges A), `GammaBA=ab/aa`; `ResidualVarianceAB=aa−ab²/bb`, `ResidualVarianceBA=bb−ab²/aa` (floored at 0); aa or bb<=0 errors.

### 3.6 Thresholds, Holding Periods and Regularization

Everything in this section lives in `lab/chan` (research only).

```go
func GaussianThreshold(sigma float64) (float64, error)  // maximizes δ(1-Φ(δ/σ)), ≈0.75179σ; sigma>0
func SmoothThresholdCounts(counts []float64, lambda float64) ([]float64, error)  // min ||c-z||² + λΣ(Δz)²
type ThresholdFit struct { Threshold, Objective float64; Counts, Smoothed []float64 }
func EmpiricalThreshold(spreads, grid []float64, lambda float64) (ThresholdFit, error)   // spreads must already be centered
type RegularizationChoice struct { Lambda float64; FitErrors, Smoothed []float64 }
func RegularizationHeel(counts, lambdas []float64) (RegularizationChoice, error)         // len(counts)>=2, len(lambdas)>=3 and strictly increasing positive
func CrossingDurations(spreads []float64) ([]int, error)            // intervals between full zero crossings (in observations)
func DurationQuantile(durations []int, q float64) (float64, error)  // q∈[0,1], linear interpolation, intervals must be >0
type DurationPopulation struct { Lower, Median, Upper float64; Samples int }  // Samples=draws
func BootstrapDurations(intervals []int, draws int, seed uint64, lower, upper float64) (DurationPopulation, error)
```

- `GaussianThreshold` excludes costs and funding; σ=1 gives about 0.7518, well below the commonly used 2; the actual Entry must be recomputed with costs (7.1).
- `EmpiricalThreshold`: `Counts[i]` is the average of two-sided over-threshold counts, smoothed by `SmoothThresholdCounts`, then the `threshold·z` maximizer is chosen (with no positive value, `Threshold=grid[0]`); `grid` must be strictly increasing and non-negative. `RegularizationHeel` picks the interior λ point with the largest normalized curvature and **returns `lambdas[0]` when there is no positive curvature**, which the caller should check.
- `CrossingDurations`: a crossing is confirmed only when a non-zero value of opposite sign appears (zero values are skipped); head and tail censored intervals are not counted.
- `BootstrapDurations`: `len(intervals)>=2`, values>0, resamples to estimate population quantiles; `lower∈[0,0.5)`, `upper∈(0.5,1]`, `draws∈[2,1e6]`; assumes i.i.d., intervals are too narrow under serial correlation.

### 3.7 Portfolios, Factors and Rotation

`FactorNeutralWeights` and `FitPCA`/`PCAModel` live in `factor/stat`; `HierarchicalRiskParity` and `LongOnlyMinVariance` live in `pkg/stats/risk` (which also has `EqualRiskContribution`, `EstimateCovariance`, `Optimize`); `FitFactorAnalysis`, `VarimaxLoadings`, `WinnerMinusLoserReturn` and `Chan*` live in `lab/chan` (research only).

```go
type NeutralAllocation struct { Weights []float64; ConstraintRank int; Gross float64; Scaled, NoResidualAlpha bool }
func FactorNeutralWeights(alpha, variance []float64, exposures [][]float64, riskAversion, grossLimit float64) (NeutralAllocation, error)
```
Maximizes `α'w − (risk/2)·w'Dw` subject to `exposures'w=0`; `variance` = idiosyncratic variance (>0); `risk>0`; an all-ones column means dollar neutral; when `grossLimit>0` it scales proportionally (stays neutral, not an exact L1).

```go
type PCAModel struct { Mean, Scale, Eigenvalues []float64; Loadings [][]float64 }  // Loadings[component][feature], eigenvalues descending
func FitPCA(rows [][]float64, components int, standardize bool) (PCAModel, error)   // rows>=2, 1<=components<=number of features
func (m PCAModel) Transform(values []float64) ([]float64, error)
func (m PCAModel) Residual(values []float64) ([]float64, error)
type FactorAnalysisConfig struct { Components, MaxIterations int; Tolerance, MinUniqueness float64; ZeroMean bool }  // MaxIterations∈[1,1e4], Tolerance>0, MinUniqueness>0 have no defaults and must be given
type FactorAnalysisModel struct { Mean []float64; Loadings [][]float64; Uniqueness []float64; NegativeLogLikelihood float64; Iterations int; FloorActive bool }  // Loadings rows = assets
func FitFactorAnalysis(ctx context.Context, rows [][]float64, config FactorAnalysisConfig) (FactorAnalysisModel, error)  // 1<=Components<assets<=256, rows>=Components+2
func (m FactorAnalysisModel) FactorScores(row []float64, posterior bool) (FactorScoreResult, error)   // Scores, Residuals
func VarimaxLoadings(rows [][]float64, kaiser bool, maxIterations int, tolerance float64) ([][]float64, error)   // rows is the loading matrix (assets×factors), assets<=256, factors<=assets; rotation preserves LL'
func WinnerMinusLoserReturn(previous, current, lookback []float64) (float64, error)
func HierarchicalRiskParity(cov [][]float64) (HRPResult, error)   // pkg/stats/risk   // HRPResult{Weights []float64; Order []int}; marginal variance>0, symmetric PSD
func LongOnlyMinVariance(cov [][]float64, maxIterations int, tolerance float64) (MinVarianceResult, error)   // pkg/stats/risk; MinVarianceResult{Weights []float64; Variance, Lambda, KKTResidual float64; Iterations int}
func ChanLongOnlyFrontier(mean []float64, cov [][]float64) (ChanFrontierResult, error)   // 2..12 assets; 21 target points; cov must be positive definite; result contains Tangency and MinimumVariance indices
func ChanInverseRiskWeights(risk []float64) ([]float64, error)
func ChanSignedTangency(mean []float64, cov [][]float64) ([]float64, error)
```
The above output numbers only and **do not generate a trading schedule**; selection rules and rebalancing cadence are the caller's. For multi-asset portfolios, HRP/minimum variance can serve as a weight baseline, while the hedge-leg β structure still comes from the Section 4 workflow.

### 3.8 Modules Outside the Main Line

`lab/afml`: AFML labels/CPCV/PBO (`CombinatorialSymmetricCV`)/Sharpe tests (`ProbabilisticSharpe`, `DeflatedSharpe`), order flow and PIN/VPIN, VID risk pricing; `lab/chan`: HMM (`FitBinaryHMM`), GARCH/ARMA/ARIMA/VAR (`FitVAR`, `SelectVAR`, `FitARMA`, `FitARIMA`, `FitGARCH`), etc.; usually not needed; check the function comments before use.

## 4. Training → Freeze → Signal → Target → Fill Evidence

### 4.1 Training Workflow (offline, training interval only)

1. Training log prices: decision-timeframe `log(close)`, trimmed by `EndAt <= TrainEnd` and `AvailableAt`, legs aligned, rows with any missing value dropped entirely, no forward fill.
2. For each candidate pair run `EngleGranger` in both Y/X directions (explicit intercept), compare residual ADF statistics and β stability, and choose the direction from training results.
3. `FitOU(residual)` and take `DiscreteHalfLife`. An empirical starting Window is about 3–5 times the discrete half-life and not less than 30 bars; this is a **pure rule of thumb with no source-book/code/test basis**, so do a sensitivity check.
4. Standardize the residual to z (training mean/std), choose Entry with `EmpiricalThreshold`+`RegularizationHeel`; Exit/Stop are chosen by the caller (e.g. 1/2 and 2 times Entry), satisfying `Stop > Entry > Exit >= 0`.
5. Quantiles from `CrossingDurations`+`BootstrapDurations` are used to estimate the order of magnitude of `MaxHold`, not as a hard deadline.
6. Cost gate: per 7.1, confirm `(|Entry|-|Exit|)·σ/(1+|β|)` covers round-trip cost, otherwise raise Entry or abandon.
7. Multi-leg baskets and cross-sectional residuals: `Johansen` with `IsCointegrated` / `CointegrationRank`; use `RegisterBaskets` (2.9) for multi-leg baskets and `RegisterResidualStatArb` (2.10) for cross-sectional residual mean-reversion.

### 4.2 Frozen Artifacts

- **Pairs strategy**: write results directly into YAML `params` (`window/entry/exit/stop/maxHold/gross`); training records (interval, data version, statistics, λ, candidates) are saved by the caller.
- **Statistical selection of parameter candidates**: `research.SelectParameters(observations []ParameterObservation, spec ParameterSelectionSpec) (ParameterArtifact, error)`.
  - `ParameterObservation{SID, Group, Candidate, BeginAt, EndAt, AvailableAt, NetReturn}` (net return, costs already deducted).
  - `ParameterSelectionSpec{TrainStart, TrainEnd, AvailableAt, MinIndependentSamples(>=2), PriorSamples(>=0), ConfidencePenalty(>=0), HACLag(>=0), ManifestID, AlgorithmVersion(both non-empty), Candidates map[string]map[string]float64}`; requires `TrainStart>0`, `TrainEnd>=TrainStart`, `AvailableAt>=TrainEnd`.
  - `Score = Mean − ConfidencePenalty·SE` (HAC standard error); the asset level shrinks toward the group and global levels by `n/(n+PriorSamples)`; non-overlapping episodes count as independent samples.
  - **No runtime consumer in the library**: the results of `SelectParameters`/`ResolveParameters` are not injected into `RegisterPairs` parameters automatically; the caller must map them back to YAML/Go code.
- **Nonlinear/regression models**: `research.DefaultModels()` (or `runner.Default().Models`) returns `*research.Models`: register a model factory first with `Models.Register(name, factory)`, then `Models.Fit(name, manifest string, features []string, params json.RawMessage, rows []TrainingSample, window TrainingWindow, availableAt int64) (ModelArtifact, Predictor, error)` (`availableAt >= window.FitAsOf`), `Models.Publish(dir, artifact)` writes an immutable content-addressed file, `Models.Load(path, asof)` and `Models.Restore(artifact, asof)` restore it. `TrainingWindow{Start, End, FitAsOf, TestStart, TestEnd, EmbargoMS, MinSamples}`; `VisibleTrainingRows` keeps only samples with `DecisionTime∈[Start,End]`, `MatureAt/AvailableAt <= FitAsOf`, `LabelEnd < TestStart-EmbargoMS` and validates ordering.

### 4.3 Acceptance Order

1. `go test ./factor/stat ./factor/research ./factor/runner ./execution` and `go vet`: prove only the software contract.
2. `banbot backtest --mode weights --config runtime.yml`: confirm signals, targets, diagnostic codes, holding days, β sign, and the notional ratio of the two legs; **confirm the price stream lets non-empty targets actually fill** (2.6).
3. `banbot backtest --mode events --config runtime.yml`: add an explicit price stream (tick or 1m), fill model, and contract units.
4. `banbot trade --dry-run --config runtime.yml`: check visibility, diagnostics, and pre-order checks, with no real fills.
5. Live trading (Section 6) requires venue-level evidence.

## 5. Execution: Cross-Venue Opportunities and the Paper Ledger

### 5.1 Opportunity Estimation (pure function, `lab/chan`, package name `chanlab`)

```go
type CrossVenueQuote struct {
    Venue, Asset, Currency                string
    Bid, Ask, BidSize, AskSize, FeeRate   float64
    AvailableCash, AvailableInventory     float64
    ObservedAtMS                          int64
}
type CrossVenueOpportunity struct {
    BuyVenue, SellVenue                               string
    Units, GrossProfit, Fees, TransferCost, NetProfit float64
}
func CrossVenueArbitrage(quotes []CrossVenueQuote, nowMS, maxAgeMS int64,
    units, transferRate, fixedTransferCost, minProfit float64) (CrossVenueOpportunity, bool, error)
```

- 2–1000 quotes; `nowMS>0`, `maxAgeMS>=0`, `units>0`; `transferRate∈[0,1)`, `fixedTransferCost>=0`, `minProfit>=0`; each quote needs non-empty `Venue/Asset/Currency`, `0<ObservedAtMS<=nowMS`, `Bid>0`, `Ask>=Bid`, `FeeRate∈[0,1)`, size/cash/inventory >=0, otherwise an error is returned.
- Only quotes from **different venues, same asset/currency, not stale** (`now-ObservedAtMS<=maxAgeMS`) are paired (differing assets are skipped without error).
- The buy side needs `AskSize>=units` and `AvailableCash >= units·Ask·(1+fee)`; the sell side needs `BidSize>=units` and `AvailableInventory>=units`.
- `gross=units·(sellBid-buyAsk)`; `fees=units·(sellBid·feeS+buyAsk·feeB)`; `transfer=units·buyAsk·transferRate+fixedTransferCost`; returns the direction with the highest net profit that is **strictly greater than** `minProfit`.
- Opportunity calculator only: no atomic settlement guarantee, and it excludes venue credit risk and FX.

### 5.2 Paper Ledger (`CrossVenuePaper` in `execution/venue`, independent of the single-account coordinator)

```go
type CrossVenueBalance struct{ Venue, Asset, Currency string; Cash, Units decimal.Decimal }
type CrossVenueLevel struct{ Price, Units decimal.Decimal }
type CrossVenueBook struct {
    Venue, Asset, Currency        string
    AtMS, PublishedMS, ReceivedMS int64               // AtMS <= PublishedMS <= ReceivedMS <= now; now-AtMS <= MaxAgeMS
    Bids, Asks                    []CrossVenueLevel    // 1..1024 levels each, prices strictly ordered (bids descending, asks ascending), best bid<=best ask
    FeeRate                       decimal.Decimal      // [0,1)
}
type CrossVenueRequest struct {
    ID                                        string   // canonical ID
    Buy, Sell                                 CrossVenueBook
    Units, MinProfit, EstimatedRebalanceCash  decimal.Decimal   // Units>0; the rest >=0
    NowMS, MaxAgeMS                           int64
}
type CrossVenueEstimate struct{ BuyNotional, SellNotional, BuyFee, SellFee, NetProfit decimal.Decimal }
type CrossVenueTransfer struct {
    ID, From, To                  string
    Units, Cash, UnitFee, CashFee decimal.Decimal
    AtMS, ArrivalMS               int64
    CompletedMS                   int64; Completed bool
}
func OpenCrossVenuePaper(absPath string, initial []CrossVenueBalance) (*CrossVenuePaper, error) // absolute path; 2–1000 venues; SQLite; on reopen the genesis balances must match
func (p *CrossVenuePaper) Close() error
func (p *CrossVenuePaper) Snapshot(ctx context.Context) (CrossVenueSnapshot, error)
func EstimateCrossVenue(r CrossVenueRequest) (CrossVenueEstimate, error)       // read-only, computed along depth; NetProfit already net of EstimatedRebalanceCash; insufficient depth returns ErrCrossVenueDepth
func (p *CrossVenuePaper) Begin(ctx context.Context, r CrossVenueRequest) (CrossVenueTrade, error) // commits only the buy leg, status "bought"
func (p *CrossVenuePaper) Exit(ctx context.Context, id string, book CrossVenueBook, now int64, unwind bool) (CrossVenueTrade, error)
func (p *CrossVenuePaper) StartTransfer(ctx context.Context, r CrossVenueTransfer) error
func (p *CrossVenuePaper) CompleteTransfer(ctx context.Context, id string, now int64) error
func (s CrossVenueSnapshot) Equity(mark decimal.Decimal) (decimal.Decimal, error)
```

- `Begin` checks the pre-positioned cash at the buy venue, the spot inventory at the sell venue, and the net margin after deducting the rebalance subsidy.
- `Exit(unwind=false)` sells at the sell venue using the caller-supplied visible book, status `complete`; `unwind=true` sells the inventory back at the buy venue using a fresh bid book, status `unwound`. `book` must belong to the corresponding venue; repeating a call with identical arguments is idempotent, conflicting arguments error.
- The two legs are non-atomic: if the sell leg fails after the buy leg fills there is no rollback, and the trade stays in the exposed `bought` state, blocking new trades and transfers out until completed or unwound (transfer-in completion is still allowed); the sale may lose money.
- Transfers: a transfer-out immediately deducts cash/inventory and fees from the source account (cash/coin fees are both deducted once at the source); the destination account is credited only via `CompleteTransfer` after `ArrivalMS`; in-transit assets count in `Equity` but cannot be traded, and fees already deducted are not counted in equity; the estimator's rebalance subsidy is not charged twice, and the actual transfer determines the realized cost.
- Displayed depth is consumed persistently per venue and `AtMS`; changing only Published/Received does not replenish it, a new observation time does.
- Uses decimal, does not infer venue tick/lot/withdrawal rules (supplied by research inputs); does not model network latency or queues; does not represent live trading. The log is capped at 100k fill/transfer identifiers.

## 6. Live-trading Boundaries (Pairs Strategy)

For common live-trading constraints and Hub/embedded-mode details see the cross-sectional factor doc; pairs-related:

| Item | Backtest / paper | Live |
| --- | --- | --- |
| Contract | `linear_perpetual`/`linear_future`, `inverse_perpetual`/`inverse_future` (base-coin settled), `spot` (same-exchange Cash-and-Carry via a separate spot market under `markets`, long-only spot leg with zero funding), and Events paper cash European options | Contracts, linear or inverse, perpetual or dated, settled in the account currency; spot/options/physical delivery rejected; a hedge-mode account needs `position_mode: hedge`/`auto` (default `oneway` refuses it) |
| Shorting | Contracts, open both directions | Same as left |
| Funding | `explicit-zero` or `required-stream` | Default/`banexg`/`hub` use Hub mode: the strategy side accepts `explicit-zero` and `required-stream` (the latter needs `funding_source`), and one must be declared explicitly; `dry_run` Hub forces `explicit-zero`; **embedded banexg binding only (non-Hub) must use `required-stream` with authoritative funding cash capability when perpetuals are traded** |
| Price | Events: tick or 1m stream; spread-type fill models need bid/ask | Real-time subscription, requires startup reconciliation |
| Precision | `QuantityStep/PriceTick/MinSteps/MinNotional` come from normalized metadata; rejected if missing | Same as left |
| Fills | No queue priority/partial fills/network failures; limit orders wait for a later quote to cross | Real fills, no fallback to paper |
| Two legs | Generated simultaneously in the same round, ledger processes them one by one | Asynchronous; an unfilled leg creates hedge error |
| Existing positions | - | Ledger attribution and startup reconciliation required first |

`explicit-zero` is only an explicit zero-fee simplification; using it for perpetual pairs underestimates funding cost. A config switch or custom provider name cannot replace real transport, metadata, account snapshot, data version, and funding evidence.

## 7. Risk, Cost, and the Backtest → Live Quantity Relationship

### 7.1 Return and Cost Approximation

Let each unit of z correspond to residual log σ; the single-pair gross return is approximately:
- Full mean reversion (`|z|` from `|Entry|` to `|Exit|`): `gross return ≈ G·σ·(|Entry|-|Exit|)/(1+|β|)`.
- One round trip turns over about `2G`, with cost about `2G·c` (`c` = one-way fee rate + slippage, measured on leg notional).
- Break-even: `σ·(|Entry|-|Exit|)/(1+|β|) > 2c`.

Ignores β drift, funding, impact cost, exit spread deviation, and drift-rebalance cost (2.6); for screening only.

### 7.2 Key Risks

- **No portfolio-level volatility targeting**: `WeightMode: "inverse_vol"` sizes open pairs relative to `1/Std`, but `TotalGross` remains a fixed NAV fraction and does not scale down aggregate exposure when market-wide volatility spikes.
- **Stop = closing, not protection**: `|z|>=Stop` realizes the loss and blocks re-entry; it does not cap single-trade loss.
- **No default time stop**: with `MaxHold:0` a spread that does not revert occupies exposure indefinitely.
- **Structural breaks** (mergers, delistings, regime shifts): `RegisterRollingPairs` mitigates gradual cointegration decay via periodic reselection, while abrupt in-period breaks still rely on `Stop`/`MaxHold`/PIT delist exits or external invalidation checks.
- **Rebalancing cost**: see 2.6; Events must be verified separately.
- **Capacity**: `research.EstimateCapacityCost(spec CapacityCostSpec{FeeRate, SlippageRate, ImpactCoefficient, MaxParticipation}, tradedNotional, adv, volatility, heldNotional, fundingRate) (CapacityCost{Participation, Fee, Slippage, Impact, Funding, Total, Feasible}, error)`: `Impact = traded·coef·vol·√(traded/adv)`; `adv>0`, `MaxParticipation∈[0,1]` (0 = unlimited); estimate only.
- **Account risk limits**: Gross and margin limits are **absolute amounts in the settlement currency**, not leverage multiples; they do not substitute for the strategy NAV fraction `Gross`.
- **Leg imbalance**: each leg is rounded by its own step size and minimum quantity (inferred), which changes the actual β hedge at small notionals.

### 7.3 Options: Capability Boundaries

Valuation functions live in `lab/afml` (research only):

```go
type EuropeanOptionSpec struct { Spot, Strike, Years, Volatility, Rate, DividendYield float64; Call bool }
type EuropeanOptionValue struct { Price, Delta, Gamma, Vega, Theta, Rho float64; GreeksValid bool }
func PriceEuropeanOption(s EuropeanOptionSpec) (EuropeanOptionValue, error)  // BSM constant volatility; Vega/Rho are per unit volatility/rate; Theta is per year
func EuropeanImpliedVolatility(s EuropeanOptionSpec, price, tolerance, maxVolatility float64, maxIterations int) (float64, error)  // Years>0
func PutCallImpliedSpot(call, put, strike, years, rate, dividendYield float64) (float64, error)
func AmericanOptionPrice(s EuropeanOptionSpec, steps int) (float64, error)  // CRR tree, steps 1..5000, continuous dividend yield, early exercise at every node
func AmericanImpliedVolatility(s EuropeanOptionSpec, premium, low, high float64, steps, iterations int, tolerance float64) (float64, error) // 0<low<high<=10, iterations<=1000, Years>0
type SurfaceOption struct { Strike, TenorDays, IV, OpenInterest float64; ExpiryMS int64; Call bool }
func OpenInterestWeightedIVSpread(quotes []SurfaceOption) (float64, error)
func VolatilitySmirk(spot float64, quotes []SurfaceOption) (float64, error)   // quotes<=10000
```

- Valuation/diagnostic tools only (no volatility smile or discrete dividends); they do not mean options can be executed.
- On the execution side only paper Events supports cash-settled European options: `Instrument.Valuation="cash_european_option"`, `Option{UnderlyingID, Right, Strike, ExpiryMS, UnderlyingStressMax}`; no early exercise, no physical delivery.
- Expiry settlement is provided by `option_expiry_source`: `SID` is the option, `EventTime` is the exact expiry, `AvailableAt` is the publication time, `Values["fixing"]` is a decimal string; values above `UnderlyingStressMax` are rejected.
- Risk reserve: long = mark value; short put = `Strike×units`; short call = `max(StressMax-Strike,0)×units`; different strikes/expiries do not offset.
- Weights, live `Trade`, and the Banexg adapter all reject cash options.

## 8. Example

For training see 4.1 (`EngleGranger`'s x is a [][]float64 with each row = [logX_i]); `hedge.Beta/Intercept` are static results, and using them with `RegisterPairs` requires the 2.7 custom path; the other parameters can be written directly in YAML.

```go
package pairs

import (
	"github.com/banbox/banbot/factor/runner"
	fstatarb "github.com/banbox/banbot/factor/strategies/statarb"
	"github.com/banbox/banbot/factor/stat"
)

func init() {
	if err := fstatarb.RegisterPairs(runner.Default(), "eth-btc", func(p *runner.Params) (fstatarb.PairsSpec, error) {
		return fstatarb.PairsSpec{
			Pairs:  []fstatarb.Pair{{Y: "ETH/USDT:USDT", X: "BTC/USDT:USDT"}},
			Field:  "close",
			Window: p.Int("window", 120),
			Band: stat.BandConfig{
				Entry:   p.Float("entry", 2),
				Exit:    p.Float("exit", 0.5),
				Stop:    p.Float("stop", 4),
				MaxHold: p.Int("maxHold", 0),
			},
			Gross: p.Float("gross", 0),
		}, p.Err()
	}); err != nil {
		panic(err)
	}
}
```

YAML is the same as 2.5, plus `prices: {source: tick, timeframe: event, field: price}` (2.6).
To reject misspelled parameters, add before build returns: `if u := p.Unused(); len(u) > 0 { return fstatarb.PairsSpec{}, fmt.Errorf("unused params: %v", u) }`.

## 9. Still Uncertain (untested)

- Whether Events produces drift-rebalance fills; fill behavior when only `expiry_ms` is raised; the real trigger scenarios for `pair-input-missing`.
- Live trading, options, cold history, and the banexg adapter are based on source code only; the harm of Patch for pairs is confirmed from code, not run end to end.
- Window = 3–5 times the half-life is a rule of thumb; the MacKinnon numbers come from memory and must be checked against authoritative tables.
