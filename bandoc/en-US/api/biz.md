---
title: "biz Package"
---

The biz package family provides the business logic layer. Dependencies point downward only (enforced by `internal/archtest`):

This page documents host/engine API. It is outside the [stable import set](../guide/strat_custom.md#sdk_imports) for strategies and its signatures may change between versions; strategy code depends only on the stable set.

| Package | Role |
|---|---|
| `biz/dashboard` | Order/balance change streams for live dashboards |
| `biz/account` | `AccountLedger`, `VenueBalances`, `Account`, the `IOrderMgr` contract |
| `biz` | Shared runtime state: `RuntimeDeps`, `TradingState`, bridge configs |
| `biz/control` | Remote commands, approvals, audit, script pre-authorization, kill switch, `CloseOrders` |
| `biz/audit` | Read-only funding and market-refresh review reports (`FundingReport`, `FlatPolicy`); no database writes or order sending |
| `biz/rolls` | Continuous-contract roll state machine |
| `biz/orders` | `SimBroker`, `TSOrderMgr`, time-series projection and admission |
| `biz/trader` | `Trader`, `NewTrader`, `BindRuntimeDeps`, job refresh, equity curve |

Offline tools live in `biz/dataio`, the gRPC feature server in `data/feaserver`, data-directory initialization in `entry/datadir` and the startup account check in `entry/preflight`. Names below keep the package that owns them in parentheses where it is not obvious.

## Task Dependencies

Current traders receive one Runtime's core state, clock, market, strategies, orders, wallets, configuration, storage, and exchange dependencies through `biz.RuntimeDeps`; `NewTrader` never falls back to dynamically finding missing state. Mutable business state such as order processing and wallets therefore belongs to the task that created it.

Order managers, wallets and traders are constructed only from `RuntimeDeps`; there is no mode unbound from a task. How dependencies are reached: markets are `deps.Markets` (an instrument's market is `deps.Symbols.MarketOf(ins)`, with its data venue `DataExchange()` and trading venue `TradeExchange()`, the latter returning an error when the market has no broker; an account's venue is `deps.Markets.AccountExchange(account)`), market identities are `deps.Core.MarketRefs()` (`[]core.MarketRef`), symbols are `deps.Symbols` (`*catalog.Catalog`, instruments identified by sid), prices are `deps.Market.Prices`, orders are `deps.Orders`, strategies are `deps.Strategies`, configuration is the `deps.Config` snapshot and the clock is `deps.Clock`.

## Main Structures

### SimBroker
The local order manager in `biz/orders` used by backtests and by simulated accounts without a trading venue; created by `InitSimOrderMgr`, its book is the `AccountLedger`.

### IOrderMgr
Order manager interface that defines basic order management methods.

Main methods:
- `ProcessOrders`: Process order requests
- `EnterOrder`: Process entry orders
- `ExitOpenOrders`: Process exit orders
- `ExitOrder`: Process single order exit
- `UpdateByDataSeries`: Update order status based on candlestick
- `ExitAndFill`: Submit an exit request for the given orders; the local (backtest/simulation) manager then fills it at the latest price (the last bar price in backtests), while execution managers only submit the exit
- `OnEnvEnd`: Handle environment end
- `CleanUp`: Clean up resources

`SimBroker` additionally implements `RelayOrders(orders)` (interface `SimOrderMgr`), which copies existing orders into new orders under this manager; `TSOrderMgr` additionally has `EditOrder(od, action)`, which submits an order modification (stop-loss/take-profit or trailing-stop change) as a pending command.

### AccountLedger
The cash, position and fee book of a simulated account (back-test, dry_run without a trading venue): an in-memory `execution/ledger.Book` driven by the instruments' rule sets, the single source of truth of that account. Order admission and sizing, fills, account valuation and liquidation all go through it; `InOutOrder` quantities, fees and currencies are taken from the results the ledger returns. It is not safe for concurrent use; the simulated order manager serialises access. Obtain it with `VenueBalances.Ledger()`, which returns nil for a real account.

Common read methods:
- `Base() string`: The account base currency (config `base_currency`)
- `Book() *ledger.Book`: The underlying book
- `Value() (ledger.AccountValue, error)`: Valuation in the base currency; `Available` is false when a mark or a conversion rate is missing, and `MissingRates`/`MissingMarks` list what is missing
- `Balances() map[string]LedgerBalance`: Cash per currency, `LedgerBalance{Free, Margin, Unsettled, Unrealized, Withdrawn}`
- `Exposure(sid int32) Exposure`: Position of an instrument, `Exposure{Long, Short, LongSellable, ShortSellable, LongToday, ShortToday, LongYesterday, ShortYesterday}`; sellable quantity excludes T+N locks and quantity reserved by working orders
- `FreeFunds() (float64, bool)`, `OpenPositions() []string`, `Rate(from, to string) (float64, bool)`
- `Deposit(currency string, amount float64, atMS int64) error` / `Withdraw(...)`: Deposit and withdrawal

### ItemWallet
The balance of one currency as `VenueBalances` shows it, a read-only snapshot: derived from the ledger in a simulated account and from the venue's balance report in a real account. Nothing is accounted here.

Main fields:
- `Coin`: Currency code
- `Available`: Cash free to use
- `Frozens`: Cash committed as margin; a real account keeps the venue's used figure under the key `*`
- `Pendings`: Cash not settled yet (T+N proceeds, declared dividends)
- `UnrealizedPOL`: Open profit of margined positions settled in this currency
- `UsedUPol`: Used unrealized profit/loss
- `Withdraw`: Cash taken out of trading

### VenueBalances
The read view of an account's money. A simulated account is backed by an `AccountLedger`, a real account by the venue's balance report (`UpdateWalletByBalances`); orders change the ledger only through the order manager, and the view accounts nothing itself.

Main fields:
- `Items`: Mapping from currency to `ItemWallet`
- `Account`: Account name
- `IsWatch`: Whether balance changes are being monitored

Methods with `Legal` in their name (`TotalLegal`, `AvaLegal`, `UnrealizedPOLLegal`, `LegalValue(kind LegalValueKind, symbols []string, withUPol bool)`) return amounts in the base currency, converted by the account's rates: the fixed rates of config `fx_rates` first, else the price of an instrument quoting the pair. A currency without a rate is not valued and is listed by `Unpriced() []string`; it is never assumed to be worth 1 or 0. `Base()` returns the base currency, `RateToBase(currency) (float64, bool)` the base-currency value of one unit, and `Value() (ledger.AccountValue, error)` the full valuation of a simulated account.

### Trader

`trader.NewTrader(deps *biz.RuntimeDeps) (Trader, *errs.Error)` constructs a trader. `FeedDataSeries(evt *orm.DataSeries) *errs.Error` drives strategy, indicators and order handling. Preserve extension fields and NULL/types in DataSeries.Values rather than reducing events to fixed OHLCV.

At a continuous-futures roll the position handling (`rolls.RollPositions`, called by the observers of `SimBroker` and `TSOrderMgr`; back-tests and embedded or Hub-hosted live / dry-run use the same function) follows `run_policy[].roll` (`auto` / `manual` / `close_only`): `auto` and `close_only` close old-contract orders with exit tag `roll` (`core.ExitTagRoll`), `auto` then reopens the same direction and quantity on the new contract, and `manual` only delivers the event; `Trader` hands the raw bar of the contract in effect to the order managers for matching and closes open dated futures with tag `expiry_guard` (`core.ExitTagExpiryGuard`) when at most `guard_days` trading days remain before expiry. See [continuous futures](../guide/strat_custom.md#continuous).


## Public Methods

Every entry below takes the owning task's `RuntimeDeps` or `*TradingState` explicitly; a missing dependency yields an error or an empty value, and no process-level state is consulted. Command-line assembly (configuration, storage, exchange, Runtime) is done by `entry`.

### InitOdSubs
`trader.InitOdSubs(deps *biz.RuntimeDeps)` initializes order subscriptions.

Implementation Details:
- Collect strategies that need to monitor order changes
- Add order subscription callbacks for each account
- Notify relevant strategies when order status changes
- Used for real-time order status monitoring

### AddBatchJob
`trader.AddBatchJob(deps *biz.RuntimeDeps, state *engine.BatchState, account, tf string, job *strat.StratJob, infoEnv *ta.BarEnv)` adds a batch job.

Parameters:
- `deps`: *RuntimeDeps - Dependencies of the owning task
- `state`: *engine.BatchState - Batch queue of the owning task
- `account`: string - Account name
- `tf`: string - Time frame
- `job`: *strat.StratJob - Strategy job
- `infoEnv`: *ta.BarEnv - Auxiliary environment; nil for main data

### TryFireBatches

`trader.TryFireBatches(deps *biz.RuntimeDeps, state *engine.BatchState, currMS int64, isWarmUp bool) int`
Try to trigger batch jobs.

Parameters:
- `currMS`: int64 - Current timestamp in milliseconds
- `isWarmUp`: bool - Whether warmup is in progress; batch callbacks still run during warmup, but the order requests they produce are not processed

Returns:
- `int` - Number of jobs still waiting

### InitDataDirAt
`datadir.InitDataDirAt(dataDir string) *errs.Error` creates the data directory layout at the given directory; an empty `dataDir` string returns an error.

### GetOdMgr
`GetOdMgr(state *TradingState, account string) IOrderMgr` returns the order manager of an account in the owning task; nil when `state` is nil or the account has no manager.

### GetAllOdMgr
`GetAllOdMgr(state *TradingState) map[string]IOrderMgr` returns a snapshot of the account-to-manager mapping.

### CleanUpOdMgr
Close the order managers owned by one task state: `CleanUpOdMgr(state *TradingState) *errs.Error`.

### InitSimOrderMgr
`orders.InitSimOrderMgr(deps *biz.RuntimeDeps, callBack FnOdCb, showLog bool, stops ...func())` initializes the local order manager.

Parameters:
- `callBack`: func(od *ormo.InOutOrder, isEnter bool) - Order callback function
- `showLog`: bool - Whether to display logs
- `stops`: ...func() - Optional stop callbacks

### InitFakeWallets
`InitFakeWallets(deps *RuntimeDeps, symbols ...string) *VenueBalances` initializes the owning task's simulated account: the account ledger is emptied and the configured `wallet_amounts` are deposited.

### TradingState.Wallet
`(s *TradingState) Wallet(account string) *VenueBalances` returns the wallet of an account in the owning task, creating an empty one when absent; `LookupWallet(account)` only reads a registered wallet and returns nil when there is none.

## Factor-engine integration

Trader.FeedDataSeries drives time-series jobs. Shared-account bridges project execution state rather than implementing another account. Factor strategies submit targets to the same account through `factor/account.AccountSink`.

[Factor API](factor.md) / [Guide](../guide/factor.md)


## Strategy orders and account state

Strategies normally call only `job.Enter`/`job.Exit`. They queue requests (the internal `strat.EnterReq`/`strat.ExitReq` values the manager methods below take; the engine submits prebuilt ones through `engine.Of(job).SubmitEnter/SubmitExit`); the manager validates, matches or sends them. Use `engine.Of(job).ProcessRuntimeOrders()` for explicit handling; an order manager is resolved from the owning task's `TradingState` and the account name.

```go
// IOrderMgr method signatures:
ProcessOrders(job *strat.StratJob) ([]*ormo.InOutOrder, []*ormo.InOutOrder, *errs.Error)
EnterOrder(exs *orm.Instrument, tf string, req *strat.EnterReq) (*ormo.InOutOrder, *errs.Error)
ExitOpenOrders(pairs string, req *strat.ExitReq) ([]*ormo.InOutOrder, *errs.Error)
ExitOrder(od *ormo.InOutOrder, req *strat.ExitReq) (*ormo.InOutOrder, *errs.Error)
UpdateByDataSeries(allOpens []*ormo.InOutOrder, evt *orm.DataSeries) *errs.Error
ExitAndFill(orders []*ormo.InOutOrder, req *strat.ExitReq) *errs.Error
OnEnvEnd(evt *orm.DataSeries) *errs.Error
CleanUp() *errs.Error
```

Embedded applications use `GetOdMgr(rt.Trading, account)`, `GetAllOdMgr(rt.Trading)` and `rt.Trading.Wallet(account)` for task state. The `pairs` argument of `ExitOpenOrders` is a comma-separated list of instrument symbols; order and position state is owned by sid, and `EnterOrder` takes an `*orm.Instrument`. Check nil: disabled accounts may have no manager.

Runtime.Accounts/AccountsMu provides mutable execution configuration shared by manager, wallet and job; the Config snapshot is read-only.

Live and dry_run order managers always come from the execution module (`TSOrderMgr`); the support status of each live capability is listed in the support matrix of [Live trading](../guide/live_trading.md). Back-tests and simulated accounts without a trading venue are accounted by `SimBroker` and `AccountLedger`. Simulation/backtest balances do not certify real available funds. Shared execution retains `Unknown` or other unresolved states, blocks ordinary position changes and rejects blind retries with new commands. Recover with the original command ID and identical content, then verify exchange evidence. See [Shared accounts and Hub](../guide/execution.md).

See [Runtime API](runtime.md) and the [strategy guide](../guide/strat_custom.md).
