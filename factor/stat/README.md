# stat: production statistical kernel

`factor/stat` holds the numerical primitives the factor runner, research and
audit code call in production. Everything research-only lives in `lab/`
([index](../../lab/README.md)); covariance estimation, linear algebra and
allocators live in [`pkg/stats/risk`](../../pkg/stats/risk). The package must not import
`factor` (the factor package depends on it through `pkg/stats/risk`, not the reverse)
and no production package may import `lab/`.

| Task | Entry points | File |
| --- | --- | --- |
| Cointegration and stationarity | `EngleGranger`, `Johansen`, `JohansenTraceCriticalValues` | [stationarity.go](stationarity.go), [johansen.go](johansen.go) |
| Pair hedge, OU spread, online filter | `Regress`, `FitOU`, `MeanStd`, `KalmanPair` | [pairs.go](pairs.go) |
| Spread models | `SpreadEstimator`, `RollingReturnCorr`, `HurstExponent`, `WilderRSI` | [spread_model.go](spread_model.go) |
| Entry/exit state machines | `BandConfig`/`BandTrader`, `CopulaConfig`/`CopulaTrader` | [pair_signal.go](pair_signal.go), [copula.go](copula.go) |
| Exposures and neutral weights | `FitPCA`, `FactorNeutralWeights` | [pca.go](pca.go), [neutral_allocation.go](neutral_allocation.go) |
| Models | `TrainRandomForest`, `RestoreRandomForest`, `RandomForest.ImpurityGains` | [forest.go](forest.go) |
| Event spans | `EventSpan`, `EventUniqueness`, `SequentialBootstrap` | [events.go](events.go) |

## Numerical boundaries

Read each function's Go comment and its adjacent `_test.go` before combining it
with another estimator. Regressions use rows of observations (`pkg/stats/risk.LeastSquares`
does the QR solve); covariance and feature columns must preserve a stable order.
Nonfinite inputs, unidentified fits, invalid dimensions and unsupported domains
return errors. Warmup/NULL values must be excluded deliberately rather than
converted to zero.

`FitOU` accepts only nonoscillating mean reversion (`-1 < Slope < 0`); discrete
and Euler half-lives are separate outputs. ADF and Engle-Granger statistics are
not Gaussian p-values. Passing validation proves the declared numerical domain,
not economic validity or profitability.

Checks: `go test ./factor/stat` and `go vet ./factor/stat`.
