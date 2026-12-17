---
title: "config package"
---

See [configuration](../guide/configuration.md) for user workflows. Embedded programs should load unified configuration with `LoadSpec` and then assemble the selected engines. A running task reads only its own `config.Spec` (`deps.Config` in dependencies), never config package variables.

## Load unified configuration

```go
args := &config.LoadOptions{
    DataDir: "/path/to/data",
    Configs: config.ArrString{"experiment.yml"},
}
spec, err := config.LoadSpec(args, false)
if err != nil {
    return err
}
effective, yamlErr := spec.EffectiveYAML(true)
if yamlErr != nil {
    return yamlErr
}
_ = effective
```

`LoadSpec(args *LoadOptions, showLog bool) (*Spec, *errs.Error)` reads default files, explicit files, inline YAML, and explicit CLI overrides. `LoadRaw` returns the merged YAML tree and per-key origins before validation (`Raw.Spec()` validates and freezes it); `ParseSpec(data, path, env)` and `ParseSpecFiles(paths, showLog, env)` parse documents without CLI arguments. Ordinary loading does not migrate, back up, or rewrite user files. Unknown configuration keys are errors that name the closest known key; root keys starting with `x-` are ignored (YAML anchors).

| Type | Contract |
| --- | --- |
| `LoadOptions` | CLI overrides for the loader: `Configs`, `ConfigData`, `DataDir`, `NoDefault`, `Env` (the `${VAR}` expansion policy; the zero value disables it), `TimeRangeOptional`, time/symbol/timeframe/stake overrides. Command-specific parameters live in each `cli/<group>` `Options`, not here. `LogOptions` holds log file/level/timezone and `Install`s the logger |
| `Raw` | Parsed YAML layers merged into one tree with the origin (file / inline / CLI / env / default) of every key; `Spec()` validates it |
| `Config` | The typed configuration body. `Policies []*RunPolicyConfig` is the single policy list; `Policies[i].Engine` selects the engine, and `TimeSeriesPolicies()` / `PoliciesOf(engine)` filter it. Keys, enums, ranges, defaults and docs are declared by struct tags (`yaml`, `schema`, `doc`) |
| `RunPolicyConfig` | Strategy name, `Engine` (`time_series` default / `factor`), `StrategyID`, `Account`, `CapitalWeight`, `Factor` (factor engine keys), `Markets` (market labels it runs on, empty for every market), timeframes, `refine_tf`, direction, pairs, `Universe`, `Roll`, `Params map[string]float64`, `PairParams`, sizing/filter options; `Def` / `DefInt` declare search parameters, and `PairDup(market, symbol)` returns the policy with one instrument's parameters (`pair_params` keyed `market@symbol` or by the symbol) |
| `Spec` | The validated, frozen configuration of one run: `View() *Config` (shared, read-only), origins, content hash, directories and display location. Engines and runtimes all hold a `*Spec`; changes derive a new one |

`LoadOptions.ExplicitFlags` records flags actually supplied. Go callers overriding YAML with zero/empty values must also set the relevant marker. `Pairs` and `TimeFrames` are comma-separated string lists split by `Init()`.

## Embedding: parsing untrusted configuration {#embedding}

Every in-process entry that parses configuration text **takes an explicit expansion policy**, `config.EnvPolicy`: the last argument of `ParseRaw`, `ParseSpec`, `ParseSpecFiles`, `ParseStored` and `UpgradeConfig`, and `LoadOptions.Env` (`LoadSpec`, `LoadRaw`, `LoadStored`). The zero value is "disabled", so forgetting to set it never reads the environment.

| Constructor | Meaning |
| --- | --- |
| `config.EnvDisabled()` | Rejects every `${VAR}` with the typed issue `env_expand_disabled` |
| `config.EnvExpandAll()` | Reads the whole process environment (command-line behaviour; only for the operator's own files) |
| `config.EnvAllow("A", "B")` | Reads only the listed variables; any other name is unset |
| `config.EnvLookup(func(name string) (string, bool))` | The caller decides the value of every name |
| `config.EnvKeepLiteral()` | Keeps `${VAR}`, `${VAR:-x}` and `$${` as plain text exactly as written: no variable is read and no issue is raised; for hosts that only store and redisplay configurations and never run them |

A `Spec` parsed with `EnvKeepLiteral()` is marked (`Spec.EnvLiteral()`): placeholder text is not a value, so `ForRuntime()` (and with it every run path) refuses it with `env_literal_not_runnable`, and `EffectiveYAML`/`MarshalYAML` of such a Spec do not escape `${` so the placeholders are written back as they were. A field that is not a string (`port: ${PORT}`) holds text and fails, or in a stored snapshot warns, like any other text of the wrong type. **Never use it for a configuration that will run**: running with a literal `${API_KEY}` as the key string is dangerous, so a run needs an expanding policy.

Every `env_*` issue carries the field path (`Issue.Field`, and the message starts with it); `env_var_missing` and `env_expand_disabled` also name the variable in the message, while `env_var_invalid` (bad syntax) gives the field only and never echoes the reference text (it may be a mistyped secret). No case contains a value. A stored snapshot (`ParseStored`) gets the same problems as warnings in `Spec.Warnings()` with the same text prefixed by the document name; with expansion unavailable a reference expands to the empty string.

A host that embeds banbot and parses user-submitted configuration (a site, a validation service) must pass `EnvDisabled()` or `EnvAllow`/`EnvLookup` for user text and never `EnvExpandAll()`. The validity check of `UpgradeConfig(raw, env)` reads variables as `env` allows too, and every reference takes its placeholder default under `EnvDisabled()`. The returned `[]config.Issue`, `*errs.Error` and `Spec.Warnings()` are safe to show to the user (expanded values are replaced by `***`), but `EffectiveYAML(false)` contains every value: show only `EffectiveYAML(true)`. A configuration that a worker must expand at run time is handed to the worker as written, not expanded by the host first.

**Showing configuration text.** `config.RedactConfigText(text)` masks the credentials of configuration text before it is shown or logged; the input need not validate. Only values are masked (credential keys, credential blocks such as `mail`, `venues`, `accounts.*.prod|test`, `markets.*.options`, notification channel credentials, DSNs and webhooks, `user:password@`); key names, key order, nesting (maps, lists, lists of maps, flow style), anchors and aliases, and comments are kept, and the output is valid YAML with the same key paths as the input. `${VAR}` placeholders are kept (a default after `:-` is masked); a `key: secret` line inside a comment is masked as well; redacting twice changes nothing. Text that is not valid YAML is handled line by line by indentation and fails closed: every line below a credential key or block (multi-line values and flow continuations included) is masked, and the input is never returned as is.

## Spec API

| API | Result/purpose |
| --- | --- |
| `View() *Config` | The read-only configuration; never write through it (`internal/archtest` rejects it) |
| `Derive(change func(*Config)) *Spec` / `DeriveForRun` / `WithDirs` / `Clone` | New spec with a changed deep copy; `DeriveForRun` also drops `api_server`, `rpc_channels` and `mail` |
| `Engines() []string` | Engines required by current policies |
| `Origin(field) (FieldOrigin, bool)` | Field origins including `Source`, `Kind` (`file`, `inline`, `cli`, `default`) and `Env` (value came from `${VAR}`) |
| `EffectiveYAML(redact bool) ([]byte, error)` | Effective YAML; true redacts secrets, and advanced paths resolve for independently loadable output |
| `Hash() (string, error)` | Effective configuration identity hash |
| `ResolvePath(field string) (string, error)` | Resolve relative to the final supplying file; `@` / `$` needs a data directory, `:memory:` keeps its meaning |
| `WithExecutionMode(mode, source string) *Spec` | Return a copy recording execution-mode override and origin |
| `ForRuntime() (*Spec, *errs.Error)` | Fill the declared defaults, validate markets, venues and accounts against the banexg registry and prepare the time-series policies; factor policies are carried unchanged |

For example, `spec.ResolvePath("data.archive")` follows the file actually supplying that field. Inline/CLI layers use the data directory or, when absent, the working directory. Missing fields, empty paths, or required path bases return errors.

`LoadRuntimeSpec(args *LoadOptions)` loads a process data directory and returns the normalized spec. `Config.CheckTimeSeriesOnly()` is the guard of time-series-only tools (the optimizer): it refuses factor policies, `data`/`execution` overrides and the `capital_weight` / `account` / `id` fields.

## Structure and validation

A policy that omits `engine` runs on the time-series engine and keeps its open `More` parameters. Explicit `time_series` / `factor` enables strategy identity (`id`), account, and capital allocation. Referenced accounts must exist, IDs must be unique within an account, and multiple strategies need explicit budgets totaling at most 1. `CapitalWeight` is distinct from `stake_rate` sizing. `ValidateLiveEnv(env string) error` is the check the live and paper paths apply to `env`: it accepts the unset value (normalized to `dry_run` later), `prod` and `dry_run`, and rejects `test`.

Canonical YAML puts factor fields directly in `run_policy[]`, shared execution defaults in `execution`, and account overrides in `accounts.<name>`. `config_version` is optional (1 or 2); the `factor` wrapper and the `execution.accounts` spelling are readable too. Duplicate spellings for the same field within one layer conflict. Advanced fields validate allowed keys and types.

Configuration must be single-document YAML with a mapping root and no duplicate keys. Later layers wholly replace `run_policy`, `wallet_amounts`, `fatal_stop`, and `historical_coverage`; other mappings normally deep-merge. See [configuration](../guide/configuration.md) for time representation changes and environment expansion.

## Markets, venues and accounts

Root `markets` is required, with at least one market. The keys of `Config.Markets map[string]*MarketConfig` are user-chosen market labels (matching `^[a-z][a-z0-9_]*$`), `Config.Venues map[string]map[string]interface{}` holds the options passed to each venue adapter, `Config.BaseCurrency` is the currency stake amounts, wallets and account equity are expressed in, and `Config.FxRates` holds fixed conversion rates (`"FROM/TO": rate`).

| `MarketConfig` field | yaml | Description |
| --- | --- | --- |
| `Profile` | `profile` | Rule profile; may be omitted when the label itself is an embedded profile (`IsRuleProfile(name)`) |
| `Venue` | `venue` | Shorthand when data and orders use the same venue; cannot be combined with `data`/`broker` |
| `Data` / `Broker` | `data` / `broker` | Data venue (must serve klines) and trading venue; a market without `broker` can only be researched and backtested |
| `Type` | `type` | Venue market type: `MarketTypes` (spot / margin / linear / inverse / option), empty for the venue default |
| `Asset` / `Kind` / `Quote` / `Settle` | `asset` / `kind` / `quote` / `settle` | Instrument filter, one value or a list; `MarketAssets` and `MarketKinds` (spot / perp / future / option) list the allowed values |
| `Adjust` | `adjust` | Price adjustment when bars are read: `MarketAdjusts` (none / pre / post), empty is pre |
| `Options` | `options` | Venue options for this market only, laid over `venues.<id>` |
| `Roll` | `roll` | Continuous-futures roll, `*RollConfig` |
| `Universe` | `universe` | The market's universe, `*UniverseConfig` |

`MarketConfig.DataVenue()` / `TradeVenue()` return a market's data venue and trading venue (the latter empty means research and backtest only). `(*Config).NormalizeMarkets()` validates `markets`, `venues`, `base_currency`, the venue binding of accounts and the `markets` of every policy and fills their defaults (called by `NormalizeRuntime`; it only consults the banexg registry and the embedded rule profiles and creates no session); when `base_currency` is omitted it can be derived only if the first `quote` of every market is the same currency. `pegged_currencies` (optional) lists the currencies priced 1:1 with `base_currency` (e.g. a stablecoin): only the base currency and these are worth 1, `ParityCurrencies()` returns that set; any other currency needs a quote or FX rate of its own and is never taken as 1 because its name contains USD. Related methods: `MarketLabels()` (market labels ascending), `PolicyMarkets(policy)` (the markets a policy runs on), `TradeVenues()` (every trading venue), `QuoteCurrencies()` (quote currencies, base currency first), `VenueOptions(venue, market)` (the merged venue options) and `UniverseOf(policy, label)` (the policy's own universe, else the market's). `SingleMarket(label, venue, marketType)` builds a one-market `markets` section for a configuration constructed in code.

`UniverseConfig` is written as `markets.<label>.universe` or `run_policy[].universe` (the latter wins): at most one producer among `Symbols` (`symbols`), `Index` (`index`), `Future *FutureUniverseConfig` (`future`: `product`/`products`, `mode` being `main` or `chain`, `depth`, `min_days`) and `Producer` + `Args` (`producer`, `args`), none meaning every instrument the market lists; `TopBy` (`top_by`: amount / quote / volume), `Max`, `MinValue` and `BackPeriod` rank the candidates, and `Filters` are the filters that follow. `ProducerKind()` returns symbols / index / future / producer / listed, and `Normalize(path)` rejects unknown keys and more than one producer.

`AccountConfig` is one trading account under root `accounts.<name>`: `Venue` (`venue`, the trading venue it is bound to, optional when there is a single trading venue), `Prod` / `Test` (`*ApiSecretConfig`, the credentials of the production and the test environment), `NoTrade`, `StakeRate`, `MaxStakeAmt`, `Leverage`, `MaxPair`, `MaxOpenOrders`, `RPCChannels` and `APIServer`. The fields of `ApiSecretConfig` are `api_key`, `api_secret`, `password`, `uid`, `token` and `extra`; which ones are required is declared by the venue and checked by `CheckCredentials(venue, secret)`. `Secret(venue, env)` selects the account's credentials for a venue and environment, `TradesOn(venue)` reports whether the account may send orders to the venue (it is bound to it, or it is an unbound paper account), and `HasCredentials()` whether it carries credentials.

Venues, market types and quote currencies are declared only under `markets`; an unknown key under `markets.<label>` is an error at load time. Credentials are not nested under a venue name: write `accounts.<name>.venue` with `prod`/`test` beside it.

`markets.<label>.roll` (`RollConfig`: `rule` (`RollKinds`: lead default / calendar / venue) / `rank` / `lead_days` / `expiry_days` / `guard_days` / `close_retry_bars`; `Normalize` validates the rule name and non-negative values, `Guard()` gives the expiry guard distance (default 1, negative disables), `CloseRetries()` the old-leg close retries in bars (back-test and live), default 5, negative disables; `on_close_fail` (`hold` default / `retry_next_session`, `CloseFail()`) decides what live does once they are used up) and `run_policy[].roll` (`RollPolicies`: `auto` default / `manual` / `close_only`, `RollPolicyOf`) configure continuous-futures rolls, see [continuous futures](../guide/strat_custom.md#continuous).

Common root structures include `DatabaseConfig` (`DbType`, `Url`, `SIDRegistryURL`, etc.), `APIServerConfig`, `UserConfig`, `PairMgrConfig`, `StratPerfConfig`, and `AccountConfig`. The configuration template is the complete YAML reference. Credentials remain in root `accounts`; execution settings do not replace actual trading authorization. The keys are described in the [configuration guide](../guide/configuration.md). `Config.LLMModels` backs `llm_models`; `GetLLMModel(name) (*llm.LLMModelConfig, error)` reads one by name and `GetLLMModelNames() []string` returns the names in ascending order. `RPCChannels` maps channel configuration and supports `wework`, `mail`/`email`, and `telegram`; root `Webhook` holds message templates. See [notifications](../guide/notifications.md).

## Strategy parameter constraints {#params}

A strategy factory can declare cross-parameter constraints with `RunPolicyConfig.Require` / `Requiref`; when the condition is false they panic with a `*BadParamError` (error code `core.ErrBadConfig`).

```go
func Demo(pol *config.RunPolicyConfig) *strat.TradeStrat {
    fast := pol.Def("fast", 5, nil)
    slow := pol.Def("slow", 20, nil)
    pol.Require(fast < slow, "fast must be less than slow")
    pol.Requiref(slow >= 2, "slow=%v is too small", slow)
    return &strat.TradeStrat{Spec: strat.Spec{WarmupNum: int(slow)}}
}
```

| API | Description |
| --- | --- |
| `(*RunPolicyConfig).Require(cond bool, msg string)` | Panics when `cond` is false |
| `(*RunPolicyConfig).Requiref(cond bool, format string, args ...any)` | Same, with a printf-style message |
| `NewBadParamError(policy, msg string) *BadParamError` | Build the error; it has `Policy` and `Message` fields, and `BanError()` returns the underlying `*errs.Error` |
| `AsBadParamError(value any) (*BadParamError, bool)` | Extract it from a `recover()` value or a wrapped error |
| `CoerceBadParamError(pol *RunPolicyConfig, recovered any) *BadParamError` | Convert any panic value from a strategy constructor into a `*BadParamError` |

## Compatibility APIs and writing

| API | Boundary |
| --- | --- |
| `ResolveDataDir(explicit)` | The explicit `--datadir` value is preferred over the `BanDataDir` environment variable and an absolute path is returned (no package state; the result travels via `Spec.DataDir()` and `Spec.StrategyDir()`); resolve prefixed paths with `Spec.ParsePath` |
| `(*Config).DumpYaml() ([]byte, *errs.Error)` / `(*Config).Desensitize() *Config` | Export the configuration as YAML / return a copy with credentials, venue options and other sensitive values masked |
| `ParseTimeRange(raw)` | Return start/end milliseconds and an error |
| `GetExportConfig(path)` / `LoadPerfsWithCoreState(inDir, state *core.State, perfCfg *StratPerfConfig)` | Export configuration / load persisted strategy performance into the given task state |

Editors use `WriteConfigAtomic(path string, expected, candidate []byte) *errs.Error`. `expected` is the original read bytes; concurrent changes reject the write. Validated atomic replacement preserves permissions. Loading does not automatically write. Venue options are read from the read-only `Spec.View()` with `VenueOptions(venue, market)`. See [Runtime API](./runtime.md) for lifecycle contracts.
