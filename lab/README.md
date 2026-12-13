# Lab: research toolbox index

`lab/afml` and `lab/chan` supply Go research primitives that no production package imports (`internal/archtest` enforces it). Choose an estimator by its input,
sampling assumptions and output contract; a book prefix is provenance, not a
second execution engine. The [statistical arbitrage guide](../bandoc/en-US/guide/statarb.md)
connects these functions to training, factor runners and execution.

| Task | Entry points | Implementation / contract |
| --- | --- | --- |
| Stationarity and cointegration | `AugmentedDickeyFuller`, `EngleGranger`, `Johansen` | [stationarity.go](../factor/stat/stationarity.go), [johansen.go](../factor/stat/johansen.go): test statistics require the appropriate critical-value distribution |
| Pair hedge, spread and duration | `Regress`, `FitOU`, `EmpiricalThreshold`, `CrossingDurations`, `BootstrapDurations` | [pairs.go](../factor/stat/pairs.go), [spreads.go](chan/spreads.go), [vidyamurthy.go](chan/vidyamurthy.go): intercept, half-life convention and observation clock are explicit |
| Online filtering and temporal state | `KalmanPair`, `FitKalmanNoise`, `LocalLevel`, `NewLaggedSpreadFilter`, `NewSourceLaggedSpreadFilter`, `FitAR`, `FitARIMA`, `FitBinaryHMM` | [pairs.go](../factor/stat/pairs.go), [kalman_fit.go](chan/kalman_fit.go), [temporal.go](chan/temporal.go), [vidyamurthy.go](chan/vidyamurthy.go), [chan_arima.go](chan/chan_arima.go), [chan_hmm.go](chan/chan_hmm.go): keep one mutable filter per run |
| Exposures, selection and allocation | `FitPCA`, `FitFactorAnalysis`, `FactorNeutralWeights`, `risk.HierarchicalRiskParity`, `risk.LongOnlyMinVariance` | [pca.go](../factor/stat/pca.go), [factor_analysis.go](chan/factor_analysis.go), [neutral_allocation.go](../factor/stat/neutral_allocation.go), [afml_hrp.go](../pkg/stats/risk/hrp.go), [afml_minvariance.go](../pkg/stats/risk/minvar.go): retain fitted feature/asset order |
| Information bars and sampling | `StandardActivityBars`, `InformationActivityBars`, `CUSUMEvents`, `SelectStationaryFFD` | [afml_bars.go](afml/afml_bars.go), [afml_labels.go](afml/afml_labels.go), [afml_ffd.go](afml/afml_ffd.go): event index and elapsed wall time have different units |
| Labels, overlap and validation | `TripleBarrierLabel`, `CalendarBarrierLabels`, `EventUniqueness`, `PurgedKFold`, `CombinatorialPurgedCV`, `RunCPCVResearch` | [afml_labels.go](afml/afml_labels.go), [afml_calendar_labels.go](afml/afml_calendar_labels.go), [afml_validation.go](afml/afml_validation.go), [afml_cpcv_research.go](afml/afml_cpcv_research.go): label end/maturity determines exclusion, not just row order |
| Models, tuning and importance | `TrainRandomForest`, `TrainSequentialBaggedClassifier`, `PurgedParameterSearch`, `RefitPurgedSearch`, `PurgedFeatureImportance` | [forest.go](../factor/stat/forest.go), [afml_bagging.go](afml/afml_bagging.go), [afml_search.go](afml/afml_search.go), [afml_completion_refit.go](afml/afml_completion_refit.go), [afml_features_importance.go](afml/afml_features_importance.go): fits belong inside each training fold |
| Options | `PriceEuropeanOption`, `EuropeanImpliedVolatility`, `AmericanOptionPrice`, `AmericanImpliedVolatility`, `VolatilitySmirk` | [options.go](afml/options.go), [options_american.go](afml/options_american.go), [option_surface.go](afml/option_surface.go): pricing functions do not establish runner settlement capability |
| Order flow and microstructure | `BulkVolumeFractions`, `VolumeSynchronizedPIN`, `KyleLambda`, `HasbrouckImpactGibbs`, `OrderFlowWindow`, `CumulativeMicroInformation` | [orderflow.go](afml/orderflow.go), [afml_orderflow_features.go](afml/afml_orderflow_features.go), [afml_micro_information.go](afml/afml_micro_information.go): preserve actual quote/flow visibility and units |
| Cross-venue opportunity | `CrossVenueArbitrage` | [chan_crossvenue.go](chan/chan_crossvenue.go): same asset/currency, executable BBO, displayed size and pre-funded balances; independent [paper execution](../execution/venue/crossvenue.go) handles the experiment lifecycle |
| Lifecycle and capacity evidence | `BoundaryFlowTWRR`, `LifecycleConcentration`, `ExecutionCostMetrics`, `LifecycleGeneralCharacteristics`, `EvaluatedCapacity` | [afml_lifecycle_report.go](afml/afml_lifecycle_report.go), [afml_general_characteristics.go](afml/afml_general_characteristics.go): use observable execution evidence and matured results |

## Numerical boundaries

Read each function's Go comment and its adjacent `_test.go` before combining it
with another estimator. Regressions use rows of observations; covariance and
feature columns must preserve a stable order. Nonfinite inputs, unidentified fits,
invalid dimensions and unsupported domains return errors. Warmup/NULL values
must be excluded deliberately rather than converted to zero.

Examples of contracts that must remain distinct: `FitOU` accepts only
nonoscillating mean reversion (`-1 < Slope < 0`); discrete and Euler half-lives
are separate outputs. ADF and Engle–Granger statistics are not Gaussian p-values.
`CrossVenueArbitrage` accepts 2–1000 quotes and fee/transfer rates in `[0,1)`.
Iterative fits and combinatorial experiments expose iteration/work/trial limits;
set them for the actual dataset rather than treating defaults as an unlimited
production workload. Passing validation proves the declared numerical domain,
not economic validity or profitability.

Run the package checks with `go test ./lab/...` and `go vet ./lab/...`. Synthetic and deterministic tests validate contracts;
research conclusions still require independent out-of-sample evidence.
