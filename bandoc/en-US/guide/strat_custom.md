You can quickly get familiar with and use our [sample strategy project](https://github.com/banbox/banstrats). Of course, you may have your own trading strategy to test. This page helps you understand how to implement a custom strategy.

## Overview
To start a new strategy, there are only two steps.

First, implement a strategy function of `func Demo1(pol *config.RunPolicyConfig) *strat.TradeStrat`.

Second, you only need to register this strategy in the current go package's `init` function.

Let's see how to implement our custom logic in the strategy function.

::: tip
We strongly recommend that you use our online AI assistant to aid in development: [Link](https://www.banbot.site/en-US/backtest/new){target="_self"}.  
While the AI assistant is very convenient, it can still make mistakes. You must check and understand the strategy code output by the AI to ensure it aligns with your logic; otherwise, the subsequent backtesting and live trading will be meaningless.
:::

::: tip Statistical arbitrage and cross-sectional strategies
Time-series strategies can also reuse engine-independent primitives: `NewRollingSpread`/`NewBandTrader` in `github.com/banbox/banbot/factor/statistics` (pair-spread z-score with entry/exit/stop hysteresis). For the shortest path to cross-sectional and pairs strategies, see [Multi-factor strategies](./factor.md).
:::

## Strategy Naming
The recommended naming format is `folder:strategy_name`. You may have many different categories of trading strategies. For easy long-term maintenance, it is recommended to put similar strategies in the same folder. The depth is not limited.

For example:
```text
root
 |-org
 |  |-ma
 |  |  |-demo.go
 |  |  |-trend.go
 | grid
 |  |-inv.go
 |-main.go
```
Above there are two valid strategy groups `ma` and `grid`. You can also continue to create subfolders in `ma` to manage strategies. Note that all strategy groups need to be registered in `main.go` in the root directory. then you can register the strategy in any go file under `ma`:  
```go
func init() {
    // Register the strategy with banbot. You can reference this strategy in the configuration file using ma:demo
    // The `init` function is a special Go function that executes automatically when the package is imported
	strat.AddStratGroup("ma", map[string]strat.FuncMakeStrat{
		"demo": Demo,
	})
}
```
```go
import (
	"github.com/banbox/banbot/entry"
	_ "github.com/banbox/banstrats/org/ma"
	_ "github.com/banbox/banstrats/grid"
)
```

## RunPolicyConfig parameters

The parameter `pol` of the strategy function is an item in the `run_policy` list in the yaml configuration file.

You can get the parameters passed in from the configuration file through `atrLen := pol.Param("atrLen", 9)` so that different parameters can be used for different symbols.
You can also define a hyperparameter using `atrLen := pol.Def("atrLen", 9, core.PNorm(7, 20))`, which works exactly the same as `pol.Param` during backtesting, but when switching to hyperparameter tuning mode, the value of `atrLen` will be randomly generated using a normal distribution with a default value of the mean and upper and lower limits of `(7, 20)`.
You can also replace `core.PNorm` with `core.PNormF` to specify a different mean and multiplier.
Similarly, you can also use `core.PUniform` to specify a uniform linear distribution hyperparameter.

Here are several complete code examples:
```go
func Demo(pol *config.RunPolicyConfig) *strat.TradeStrat {
    atrLen := pol.Param("atrLen", 9)
    atrLen1 := pol.Def("atrLen1", 9, core.PNorm(3, 20))
    atrLen2 := pol.Def("atrLen2", 9, core.PNormF(3, 20, 12, 1))
    atrLen3 := pol.Def("atrLen3", 9, core.PUniform(3, 20))
    return &strat.TradeStrat{
        WarmupNum: max(int(atrLen), int(atrLen1), int(atrLen2), int(atrLen3)),
    }
}
```
You can set the corresponding policy parameters in `yml`, which will overwrite the default values above:
```yaml
run_policy:
  - name: demo:demo
    params:
      atrLen: 9
      atrLen1: 10
      atrLen2: 11
      atrLen3: 12
    other1: value1
    other2: 123
    other3: 1.23
```
::: warning Tips
Each item in the yaml configuration `run_policy` corresponds to a call to the strategy function, generating a strategy with specific parameters.
The same strategy can appear in multiple `run_policy` items, that is, the same strategy function may be executed multiple times.
The `*strat.TradeStrat` returned by the strategy function will be applied to multiple varieties, corresponding to multiple `*strat.StratJob`.
Therefore, any variables related to a single symbol should not be saved in the strategy function, but should be saved through `*strat.StratJob.More`.
The `TradeStrat` and its closures are shared by all symbols and accounts of the strategy, so counters or flags kept in a closure are overwritten by different symbols.
The variables in the strategy function should remain unchanged. Otherwise, it will lead to unexpected states.
:::

### Parameter validation {#require}

Validate parameters in the constructor with `pol.Require(cond, msg)` or `pol.Requiref(cond, format, args...)`. When the condition fails, construction of that strategy fails and is reported as a configuration error (BadConfig) instead of a runtime crash; genuine runtime errors (such as a nil dereference) are not reclassified as configuration errors.
```go
func Demo(pol *config.RunPolicyConfig) *strat.TradeStrat {
    fast := pol.DefInt("fast", 10, core.PNorm(5, 30))
    slow := pol.DefInt("slow", 30, core.PNorm(20, 100))
    pol.Require(fast < slow, "require fast < slow")
    return &strat.TradeStrat{WarmupNum: slow * 3}
}
```

## strat.TradeStrat Strategy Object

`TradeStrat` provides a wealth of property configurations and callback functions. Use `OnData` for new strategies; `OnBar` remains a supported K-line compatibility callback.

Common public fields of `TradeStrat` (other configuration fields omitted):
```go
type TradeStrat struct {
	Name          string  // The strategy name does not need to be set and will be automatically set to the name used during registration
	Version       int     
	WarmupNum     int     // candle preheating length
	OdBarMax      int     // Max bars a backtest simulates forward to find unfinished positions, default 500; run_policy.order_bar_max takes precedence
	MinTfScore    float64 // Minimum time cycle quality, default 0.75
    WsSubs        map[string]string    // websocket subscription: core.WsSubKLine, core.WsSubTrade, core.WsSubDepth
	DrawDownExit  bool    // Whether to enable retracement stop loss (i.e. trailing stop loss)
    HedgeOff      bool    // turn off future hedge mode
	BatchInOut    bool    // Whether to batch execute entry/exit after main OnData(RoleMain)/OnBar
	BatchInfo     bool    // Whether to batch process after auxiliary OnData(RoleInfo)/OnInfoBar
	StakeRate     float64 // Relative basic amount billing rate
	SignalMaxDelaySecs int32 // signal_push: max follow delay (seconds) of this strategy's signals, 0 = use signal_push.max_delay_secs; one order overrides it with EnterReq.Infos["max_delay_secs"]
    StopLoss      float64 // Default stop loss rate for all orders opened by this strategy (without leverage).
	StopEnterBars int     // If the limit order exceeds the given K line and still does not enter the market, it will be cancelled
	OrderOnRotation string // Old job after its symbol is rotated out: "open" keeps allowing new orders while it holds orders; whether positions are closed is set by pairmgr.pos_on_rotation
	EachMaxLong   int      // max number of long open orders for one pair
	EachMaxShort  int      // max number of short open orders for one pair
	RunTimeFrames []string // Allowed running periods; when omitted, use the current Runtime configuration snapshot default
	RefineTF      interface{} // Strategy default order-matching timeframe, e.g. "5m", 12, "3-6"; an explicit run_policy.refine_tf takes precedence
	Outputs       []string // The content of the text file output by the strategy, where each string is one line
	Policy        *config.RunPolicyConfig

	OnDataSubs          func(s *StratJob) []*DataSub
	OnData              func(s *StratJob, data DataEvent)
	OnWsData            func(s *StratJob, evt *orm.DataSeries)
	OnSymbols           func(items []string) []string
	OnPostApi           FnOnPostApi
	OnPairInfos         func(s *StratJob) []*PairSub                        // The strategy requires additional data on other types or periods
	OnStartUp           func(s *StratJob)                                   // Callback at startup. Called before the first execution
	OnBar               func(s *StratJob)                                   // Callback function for each K line
	OnInfoBar           func(s *StratJob, e *ta.BarEnv, pair, tf string)   // Other dependent bar data
    OnWsTrades          func(s *StratJob, pair string, trades []*banexg.Trade) // Websocket public trade data
    OnWsDepth           func(s *StratJob, dep *banexg.OrderBook)               // Websocket order book
    OnWsKline           func(s *StratJob, pair string, k *banexg.Kline)        // websocket real-time kline(may unfinish)
	OnBatchJobs         func(jobs []*StratJob)                             // All target jobs at the current time, used for bulk opening/closing of orders
	OnBatchInfos        func(tf string, jobs map[int32]*JobEnv)            // All info marked jobs at the current time, used for batch processing (open/close requests here are not submitted automatically)
	OnCheckExit         func(s *StratJob, od *ormo.InOutOrder) *ExitReq     // Custom order exit logic
	OnOrderChange       func(s *StratJob, od *ormo.InOutOrder, chgType int) // Order update callback
	GetDrawDownExitRate CalcDDExitRate                                     // Calculate the ratio of tracking profit taking, drawdown, and exit
	PickTimeFrame       PickTimeFrameFunc                                  // Choose a suitable trading cycle for the specified currency
	OnShutDown          func(s *StratJob)                                  // Callback when each strategy task stops
	OnStratExit         func()                                             // Callback when strategy config exits, executed after all OnShutDown
}
```
:::tip tip
`MinTfScore` is a score calculated for each trading pair over a specified period of k-line data, based on factors such as price movement and the proportion of the bar's real body. It is used to filter out trading pairs with insufficient movement or volatility, or to determine the optimal trading period for a pair. The default threshold is set to 0.75, and trading pairs with scores below this threshold will be filtered out. To disable this filter, set the threshold to a very small non-zero value such as 0.0001.
:::

## Simple strategy example

Use the unified callback for new strategies. This complete example registers as `data:demo`. Setting OnData together with OnBar or OnInfoBar panics during construction; later OnBar examples remain valid when used separately. Route auxiliary and custom events with RouteData.

```go
package dataexample

import (
    "github.com/banbox/banbot/config"
    "github.com/banbox/banbot/strat"
    ta "github.com/banbox/banta"
)

func init() { strat.RegisterStrategy("data:demo", Demo) }

func Demo(pol *config.RunPolicyConfig) *strat.TradeStrat {
    return &strat.TradeStrat{
        WarmupNum: 100,
        OnData: strat.RouteData(strat.DataHandlers{
            Main: func(s *strat.StratJob, data strat.DataEvent) {
                fast, slow := ta.SMA(s.Env.Close, 5), ta.SMA(s.Env.Close, 20)
                cross := ta.Cross(fast, slow)
                if s.IsWarmUpState() { return }
                if cross == 1 {
                    _ = s.OpenOrder(&strat.EnterReq{Tag: "cross_up", Log: true})
                } else if cross == -1 {
                    _ = s.CloseOrders(&strat.ExitReq{Tag: "cross_down", Log: true})
                }
            },
        }),
    }
}
```


```go
package ma

import (
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/strat"
	ta "github.com/banbox/banta"
)

func init() {
	// Register the strategy in Banbot, and use ma: demo in the configuration file to reference this strategy later
	// `init`The function is a special function in Go that will be executed immediately when the current package is imported
	strat.AddStratGroup("ma", map[string]strat.FuncMakeStrat{
		"demo": Demo,
	})
}

func Demo(pol *config.RunPolicyConfig) *strat.TradeStrat {
	smlLen := int(pol.Def("smlLen", 5, core.PNorm(3, 10)))
	bigLen := int(pol.Def("bigLen", 20, core.PNorm(10, 40)))
	return &strat.TradeStrat{
		WarmupNum: 100,
		OnBar: func(s *strat.StratJob) {
			e := s.Env
			ma5 := ta.SMA(e.Close, smlLen)
			ma20 := ta.SMA(e.Close, bigLen)
			maCrx := ta.Cross(ma5, ma20)

			if maCrx == 1 {
				s.OpenOrder(&strat.EnterReq{Tag: "open"})
			} else if maCrx == -1 {
				s.CloseOrders(&strat.ExitReq{Tag: "exit"})
			}
		},
	}
}
```
> You can use indicators in any callback function, but note that **all indicators must be called unconditionally once in the primary `OnData` handler**; otherwise, indicator calculations may be incorrect.

## banta: Technical Analysis Library
The high-performance indicator library [banta](https://github.com/banbox/banta) is used in banbot. It caches the calculation state of indicators for each bar, which is the key to the high performance of banbot. See the [banta upstream repository](https://github.com/banbox/banta) and [Go API](https://pkg.go.dev/github.com/banbox/banta) for indicators and call signatures.

`banta.BarEnv` and `banta.Series` are two key structures in banta.

`banta.BarEnv` is the operating environment of a technical indicator, which stores information such as the symbol and time period.
A strategy task will require at least one `banta.BarEnv`. If other symbols or time periods are subscribed through `OnPairInfos`, multiple operating environments will be required.
Within one Runtime, jobs can share a BarEnv for the same instrument (sid) and timeframe; different Runtimes have independent environments.

`banta.BarEnv` has several built-in original `Series`, namely: `Open`, `High`, `Low`, `Close`, `Volume`, which respectively save the sequence information of opening price, highest price, lowest price, closing price, and trading volume.

`Series` is a special structure in `banta` for storing serialized data. All technical indicator functions in `banta` receive one or more `Series`, and return a `Series` after calculation.

Current exports also include: `VWMA/VWAP`, `DEMA/T3/TEMA/MAMA/SSF/SWMA/TRIMA/VIDYA/ZLMA`, `DMI/ADX/AROONOSC/DX/SAR/PSAR/Ichimoku/KST`, `StochF/STOCHF/ULTOSC/Fisher/ROCR/TRIX/TSI/DPO/MOM/WilliamsPercent`, `Squeeze/NATR/Supertrend/Donchian/KeltnerChannel/PMAX`, `CMF/ADL/ADOSC/EFI/OBV/VPCI/MFI`, `LinReg/Slope/Correlation/LINEARREG_ANGLE`, `PivotHigh/PivotLow`, and `CDL*` candlestick patterns. Multi-return functions must receive values in the documented order.

You can use `Series.Get(0)` to get the latest value of a series, such as `e.Close.Get(0)` to get the latest closing price;
You can also use `Series.Range(0,5)` to get the 5 most recent values ​​of a series, which returns up to five values as a `[]float64` slice; insufficient history produces fewer.

When performing multiple repeated calculations at the same bar time (such as running the same batch of strategies on multiple accounts in real trading), `Series` will automatically use cached results to avoid repeated calculations.

For the Bollinger Bands indicator `banta.BBANDS`, which returns three parts `upper/mid/lower`, you need to extract them into three sequence objects as follows:
```go
    upper, mid, lower := ta.BBANDS(e.Close, 10, 2, 2)
```
Then you can execute `Get(i)` for `upper/mid/lower` to get the value.
::: tip Indicator operation tips
`banta` is an event-driven technical indicator library. The `OnBar` function will be executed once for each candle, which means that each time the technical indicator is called, only the latest value will be updated to `Series`.
Instead of vectorized calculation like `ta-lib`, all historical series are calculated at once.

`Series` saves the latest status of each indicator calculation. When a new candle is received, it will be quickly calculated from the last calculation status without repeating all the data of the series.

For example, `banta.EMA` requires the previous moving average value when calculating, and the `ta-lib` vector indicator library needs to calculate from scratch given the entire column of historical data, while `banta` will only calculate once from the last cached value.
:::
## Custom indicators

You can implement your custom indicator logic quickly and easily, taking `Highest` as an example:
```go:line-numbers {1}
func Highest(obj *ta.Series, period int) *ta.Series {
	res := obj.To("_hh", period)
	if res.Cached() {
		return res
	}
	if obj.Len() < period {
		return res.Append(math.NaN())
	}
	resVal := slices.Max(obj.Range(0, period))
	return res.Append(resVal)
}
```
The above is a simple technical indicator of the highest value in a specified period. The first 4 lines of all technical indicators are almost similar. A `Series` object is derived from `obj` to save the results.
The `_hh` and `period` parameters are used as hashes here.

In fact, `Series` has a member attribute:
```go
Subs  map[string]map[int]*ta.Series
```
It saves all `Series` derived from this `Series`. In essence, all `Series` in the strategy are derived from the original `Open/High/Low/Close/Volume`.

Since the indicator function only updates one value each time it is called, when the length of lines 6-8 is insufficient, nan is directly returned. Line 9 is the key to this indicator, which calculates the maximum value of the most recent n series and returns it.

## More complex custom indicators

Your custom indicator may sometimes need to cache more intermediate state information. In this case, you can customize the structure and save it in `Series.More`.
```go:line-numbers {1}
type sumState struct {
	sumVal float64
	addLen int
}

func Sum(obj *ta.Series, period int) *ta.Series {
	res := obj.To("_sum", period)
	if res.Cached() {
		return res
	}
	sta, _ := res.More.(*sumState)
	if sta == nil {
		sta = &sumState{}
		res.More = sta
	}
	curVal := obj.Get(0)
	if math.IsNaN(curVal) {
		// Invalid input value, reset and restart accumulation
		curVal = 0
		sta.sumVal = 0
		sta.addLen = 0
	} else {
		if sta.addLen < period {
			sta.sumVal += curVal
			sta.addLen += 1
		} else {
			oldVal := obj.Get(period)
			if math.IsNaN(oldVal) {
				sta.sumVal = 0
				sta.addLen = 0
			} else {
				sta.sumVal += curVal - oldVal
			}
		}
	}
	if sta.addLen < period {
		return res.Append(math.NaN())
	}
	return res.Append(sta.sumVal)
}
```
The above is an indicator that calculates the sum of the sequences of the most recent n periods. Lines 11 to 39 can actually be replaced by the following line, but the above approach of caching the last calculation result is significantly more efficient than the following two loops.
```go
    // gonum.org/v1/gonum/floats
    return res.Append(floats.Sum(obj.Range(0, period)))
```
## Strategy Warmup

Most indicators have an unstable startup period during which they are either unavailable (NaN) or calculated incorrectly. This can cause inconsistencies because the banbot does not know how long this unstable period should be.
To solve this problem, the `WarmupNum` property can be set for the strategy. This should be set to the maximum number of candlesticks required for the strategy to calculate a stable indicator.

For additional symbols or periods that `OnPairInfos` subscribes to, you can specify them in its return value:
```go
    OnPairInfos: func(s *strat.StratJob) []*strat.PairSub {
        return []*strat.PairSub{
            {Pair: "_cur_", TimeFrame: "1h", WarmupNum: 30},
        }
    },
```
The above additional subscription is for the `1h` period candle of the current symbol, and the preheating quantity is 30.

## Use CandleSticks of other periods/symbols {#info_bar}

Your strategy may not only require a single symbol and a single period, but sometimes you may need candlesticks of other periods or other symbols. You can subscribe and use them through `OnPairInfos` and `OnInfoBar`.

```go
package ma

import (
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/strat"
	ta "github.com/banbox/banta"
)

type Demo2Sta struct {
	bigDirt int
}

func Demo2(pol *config.RunPolicyConfig) *strat.TradeStrat {
	smlLen := int(pol.Def("smlLen", 5, core.PNorm(3, 10)))
	bigLen := int(pol.Def("bigLen", 20, core.PNorm(10, 40)))
	return &strat.TradeStrat{
		WarmupNum: 100,
		OnPairInfos: func(s *strat.StratJob) []*strat.PairSub {
			return []*strat.PairSub{
				{Pair: "_cur_", TimeFrame: "1h", WarmupNum: 30},
			}
		},
		OnStartUp: func(s *strat.StratJob) {
			s.More = &Demo2Sta{}
		},
		OnBar: func(s *strat.StratJob) {
			e := s.Env
			m, _ := s.More.(*Demo2Sta)
			ma5 := ta.SMA(e.Close, smlLen)
			ma20 := ta.SMA(e.Close, bigLen)
			maCrx := ta.Cross(ma5, ma20)

			if maCrx == 1 && m.bigDirt > 0 {
				s.OpenOrder(&strat.EnterReq{Tag: "open"})
			} else if maCrx == -1 {
				s.CloseOrders(&strat.ExitReq{Tag: "exit"})
			}
		},
		OnInfoBar: func(s *strat.StratJob, e *ta.BarEnv, pair, tf string) {
			m, _ := s.More.(*Demo2Sta)
			ma5 := ta.SMA(e.Close, smlLen)
			ma20 := ta.SMA(e.Close, bigLen)
			m.bigDirt = ta.Cross(ma5, ma20)
		},
	}
}
```
The above is a moving average crossover strategy that combines both large and small timeframes. It enters the market only when the short moving average is above the long moving average on the larger timeframe, and the short moving average crosses above the long moving average on the smaller timeframe.

This strategy can be configured in the YML file to run on a `5m` small timeframe, while internally it specifies the subscription to `1h` large timeframe data. In `OnPairInfos`, `_cur_` represents the current trading pair. If other trading pairs are needed, you can hardcode the value in this section. `PairSub.Market` may name a market label and `Pair` may be written as `label@symbol`; without a label the symbol is resolved in the market of the current instrument first and then in the other markets of the runtime (an ambiguous name is an error that asks for the label). A symbol that cannot be found is skipped silently.

::: tip Tip
`OnInfoBar` is solely intended for the consumption of additional candlestick data. Please refrain from executing logic related to opening/closing positions or updating stop-loss orders within this function.
:::

## Reference data: other symbols or timeframes {#ref_kline}

Strategies that use `OnData` can declare read-only K-line reference subscriptions with `RefKlineSub`; no trading job is created for the referenced symbol.

| Method | Description |
| --- | --- |
| `s.RefKlineSub(symbol, timeframe string, warmupNum ...int) *DataSub` | An empty `symbol` or `_cur_` means another timeframe of the current symbol; `BTC` or `BTC/USDT:USDT` are also accepted and resolved in the market of the current instrument first and then in the runtime's other markets; `label@symbol` (for example `us_stock@AAPL`) names the market and is required when the name is ambiguous. When `warmupNum` is omitted, `TradeStrat.WarmupNum` is used |
| `s.RefEnv(symbol, timeframe string) *ta.BarEnv` | The synchronized K-line environment of that subscription; `nil` until its first bar arrives, after which `Open/High/Low/Close/Volume/Quote/BuyVolume/TradeNum` are all available |
| `s.Data(sub *DataSub) *DataFields` | The data view of a subscription; a nil `sub.Ins` means the current symbol |

Each reference bar arrives as an auxiliary (`Info`) event. Calculate indicators in that event and let the main callback only read the result:

```go
type refState struct{ btcUp bool }

func RefDemo(pol *config.RunPolicyConfig) *strat.TradeStrat {
    return &strat.TradeStrat{
        WarmupNum: 100,
        OnStartUp: func(s *strat.StratJob) { s.More = &refState{} },
        OnDataSubs: func(s *strat.StratJob) []*strat.DataSub {
            return []*strat.DataSub{s.RefKlineSub("BTC/USDT:USDT", "1h", 100)}
        },
        OnData: strat.RouteData(strat.DataHandlers{
            Info: func(s *strat.StratJob, d strat.DataEvent) {
                env := s.RefEnv("BTC/USDT:USDT", "1h")
                if env == nil { return }
                s.More.(*refState).btcUp = env.Close.Get(0) > ta.SMA(env.Close, 20).Get(0)
            },
            Main: func(s *strat.StratJob, d strat.DataEvent) {
                if s.IsWarmUpState() || !s.More.(*refState).btcUp { return }
                _ = s.OpenOrder(&strat.EnterReq{Tag: "btc_trend", Log: true})
            },
        }),
    }
}
```
For K-line subscriptions, `DataFields.BarEnv()` returns a full `*ta.BarEnv` (likewise non-`nil` only after the first bar, and always `nil` for non-K-line sources), so indicators that need full OHLCV such as `ta.MFI(env, 14)`, `ta.WillR(env, 14)` and `ta.HeikinAshi(env)` can be used directly on reference data.

### Built-in derivatives data

Built-in sources such as funding rate, open interest and mark/index/premium K-lines are subscribed by name in `OnDataSubs` and arrive as `Custom` events; download the data first:
```go
OnDataSubs: func(s *strat.StratJob) []*strat.DataSub {
    return []*strat.DataSub{
        {Source: orm.SeriesSourceFundingRate, TimeFrame: "8h", WarmupNum: 3},
        {Source: orm.SeriesSourcePremiumKline, TimeFrame: "1h", WarmupNum: 3},
    }
},
OnData: strat.RouteData(strat.DataHandlers{
    Custom: func(s *strat.StratJob, d strat.DataEvent) {
        if d.Source == orm.SeriesSourceFundingRate { s.More.(*derivState).funding = d.Float64("rate") }
    },
    Main: func(s *strat.StratJob, d strat.DataEvent) { /* ... */ },
}),
```
Fields, default timeframes, downloading and backtest semantics of each source are covered in [Custom time-series data](./custom_data); a complete strategy is `derivatives.go` in [banstrats/examples/tsfeatures](https://github.com/banbox/banstrats/tree/main/examples/tsfeatures).

## Intraday session helpers {#intraday}

`StratJob` has built-in intraday/session statistics without lookahead; their state is kept per job (symbol). Anchor arguments are UTC minutes of the day (`0`-`1439`, taken modulo 1440); the `btime` package provides common anchors such as `btime.NewYorkOpenMinutes` (13:30 UTC), `btime.LondonCashOpenMinutes` (08:00 UTC) and `btime.AsiaCloseMinutes` (08:00 UTC).

| Method | Description |
| --- | --- |
| `OpeningRange(anchorMinutesUTC, rangeMinutes int) OpeningRangeSnapshot` | Opening range over `[anchor, anchor+rangeMinutes)`: `Open/High/Low/Close/Mid/Width/Volume` |
| `OpeningRangeWithOpts(anchorMinutesUTC, rangeMinutes int, opts OpeningRangeOptions) OpeningRangeSnapshot` | Same; `AllowSingleBarFallback` lets a timeframe coarser than the range fall back to a single bar (`DegradedSingleBar=true`) |
| `SessionRange(startMinUTC, endMinUTC int) SessionRangeSnapshot` | Range of a recurring session window (may cross midnight, e.g. 22:00-02:00); fields include `Completed/JustCompleted/InSession/InPostSession` |
| `PrevDayOHLC(anchorMinutesUTC int) (PrevOHLC, bool)` | `Open/High/Low/Close/Pivot/Range/Volume` of the previous complete trading day |
| `PrevNDaysStats(anchorMinutesUTC, nDays int) (PrevNDaysSummary, bool)` | Statistics over the last `nDays` (1-366) complete trading days: `HH/HC/LC/LL/AvgRange/DualThrustRange/History`, etc. |
| `DualThrustBands(anchorMinutesUTC, nDays int, k1, k2 float64) (upper, lower, dayOpen float64, ok bool)` | Dual Thrust bands: `dayOpen +/- k x Range` |
| `RBreakerLevels(anchorMinutesUTC int) (RBreakerSnap, bool)` / `RBreakerLevelsBy(anchorMinutesUTC int, f1, f2, f3 float64)` | The six R-Breaker levels plus today's running open/high/low |

Notes:
- Before `Ready` (`Completed` for `SessionRange`) the range values such as `High/Low` are 0, so an unfinished range never leaks; `Applicable=false` means the current timeframe does not fit (1d or coarser, range not aligned to the timeframe, or timeframe coarser than the range without single-bar fallback), and no result will appear.
- With a non-zero anchor, `PrevDayOHLC` and related methods do not treat an incomplete leading day as the previous day; warmup should cover at least one full trading day, and do not trade while `ok` is `false`.
- Call them on every bar in the main callback so their state advances with the bars; repeated calls within one bar return the same result.
- Without an environment (`s.Env==nil`) they return zero values and `false`.

```go
Main: func(s *strat.StratJob, _ strat.DataEvent) {
    orb := s.OpeningRange(btime.NewYorkOpenMinutes, 30) // call on every bar
    if !orb.Ready || !orb.InPostRange || s.GetOrderNum(0) > 0 { return }
    if c := s.Env.Close.Get(0); c > orb.High {
        // Stop at the range midpoint, size by risk rate
        _ = s.OpenOrder(&strat.EnterReq{Tag: "orb_long", StopLoss: orb.Mid, TakeProfitVal: orb.Width * 2, RiskRate: 0.005})
    }
},
```
The run timeframe must not be larger than the range (e.g. `run_timeframes: [15m]` with a 30-minute range). See `orb.go` in [banstrats/examples/tsfeatures](https://github.com/banbox/banstrats/tree/main/examples/tsfeatures) for a complete example.

## Strategies that run on every market {#multi_market}

One strategy source can run on crypto, US stocks, A-shares and futures: the markets are chosen by the configuration (`markets`, `run_policy[].markets`, `base_currency`, `fx_rates`), the strategy has no market branches. The conventions:

- **Instrument**: `s.Ins` (`*orm.Instrument`) is the current instrument and `s.Ins.ID` its sid; the same symbol in two markets is two instruments and two jobs. In the configuration `label@symbol` (e.g. `us_stock@AAPL`) names the market; in code use `Catalog.Lookup(symbol, market...)`, which returns an "ambiguous" error when several markets list the symbol and no label was given.
- **Amounts are in the base currency**: `EnterReq.LegalCost/CostRate/RiskRate` and `stake_amount` are amounts in the account `base_currency`, whatever the instrument is quoted in; the framework converts them with the FX rates, multiplier, margin and lot rules into a quantity. The minimum order is decided by the rule set of the instrument (100-share board lot for A-shares, step and minimum notional for crypto); a request below it is rejected (`below_lot`, ...), there is no global minimum amount. `Amount` is a quantity and must still lie on the lot/step grid. `Leverage` only matters for instruments with adjustable leverage (`s.Rules().AdjustableLeverage`).
- **Rules**: `s.Rules()` gives `ShortAllowed`, `SellLockDays`, `Lot`, `MinNotional`, ...; open a short only when `s.Rules().ShortAllowed` is true.
- **Calendar and session**: `s.Cal()`, `s.TradingDay()`, `s.IsOpen()`, `s.MinutesSinceOpen()`, `s.MinutesToClose()` (`ok=false` around the clock), e.g. no entry in the first 30 minutes after the open and flat in the last 10:
  ```go
  if m, ok := s.MinutesSinceOpen(); ok && m < 30 { return }
  if m, ok := s.MinutesToClose(); ok && m <= 10 { /* close */ }
  ```
- **Position**: `s.Exposure()` reads long/short quantity, `Sellable` (T+1 lock and working orders deducted), today/yesterday quantity, average cost and open profit (settlement and base currency) from the account ledger; `LongOrders/GetOrders` are the strategy's order view.
- **Events**: set `TradeStrat.OnEvent`; one callback receives every non-market event: `EvtSessionOpen/SessionClose/DayRoll/CorpAction/ContractRoll/Suspend/Resume/OrderRejected`. A refusal (`evt.Reject.Reason`: `below_lot`, `no_short`, `not_sellable`, `suspended`, `limit_up`, `fx_unavailable`, `insufficient_funds`, `rounds_to_zero`, ...) does not make `OpenOrder`/`CloseOrders` return an error; it is delivered as `EvtOrderRejected` and counted in the report's `rejectCounts`. Nothing is delivered during warm-up. Fields and order: [strat API](../api/strat.md#facts).
- **Fundamentals**: declare `strat.FinSub(orm.FinValuation, "", "roe", "pe_ttm")` in `OnDataSubs` and read `s.Fin(sub).Float("roe")`: the latest report that was public at the end of the bar, no look-ahead.

Built-in examples (`strat/examples`, strategy names `examples:ma_cross`, `examples:quality_stock`). `ma_cross` uses only the generic API:

```go
func MACross(pol *config.RunPolicyConfig) *strat.TradeStrat {
    fast := pol.DefInt("fast", 5, core.PNorm(3, 10))
    slow := pol.DefInt("slow", 20, core.PNorm(15, 60))
    stake := pol.Def("stake", 0, nil) // base-currency amount, 0 = the configured stake_amount
    return &strat.TradeStrat{
        WarmupNum: slow + 2, EachMaxLong: 1, EachMaxShort: 1,
        OnBar: func(s *strat.StratJob) {
            fastMA, slowMA := ta.SMA(s.Env.Close, fast), ta.SMA(s.Env.Close, slow)
            // state-based exit: a refused close (e.g. A-share T+1) is retried on the next bar
            if fastMA.Get(0) < slowMA.Get(0) && len(s.LongOrders) > 0 {
                _ = s.CloseOrders(&strat.ExitReq{Tag: "ma_down", Dirt: core.OdDirtLong})
            }
            switch ta.Cross(fastMA, slowMA) {
            case 1:
                if len(s.LongOrders) == 0 { _ = s.OpenOrder(&strat.EnterReq{Tag: "ma_up", LegalCost: stake}) }
            case -1:
                if s.Rules().ShortAllowed && len(s.ShortOrders) == 0 {
                    _ = s.OpenOrder(&strat.EnterReq{Tag: "ma_down", Short: true, LegalCost: stake})
                }
            }
        },
        OnEvent: func(s *strat.StratJob, evt *strat.Event) {
            if evt.Kind == strat.EvtOrderRejected { log.Warn("order rejected", zap.String("reason", evt.Reject.Reason)) }
        },
    }
}
```

`quality_stock` is the stock example: it enters only when the fundamentals pass (`roe >= min_roe`, `0 < pe_ttm <= max_pe`), not in the first `skip_open` minutes after the open nor in the last `exit_before_close` minutes, sells only `Exposure().Long.Sellable` before the close (T+1-locked shares are carried to the next day), leaves when the fundamentals turn bad, re-arms its once-a-day entry on `EvtDayRoll` and records `EvtCorpAction`/`EvtOrderRejected`. The complete configuration that runs on three markets is example 5 in `doc/config.yml`.

## Continuous futures and automatic rolls {#continuous}

A strategy runs on the continuous instrument: bars, indicators and signals are the stitched, adjusted series of the roll table, while orders, positions and fills live on the actual contracts at raw prices. `job.Mapped()` returns the contract in effect, `run_policy[].roll` (`auto` / `close_only` / `manual`) decides how positions are handled at a roll, and the strategy learns of a roll and of a rejected new leg through `EvtContractRoll` and `EvtOrderRejected`. Instrument selection, the roll table configuration, roll policies, the expiry guard, the strategy API and examples are in [Continuous futures and automatic rolls](./continuous_futures.md).
