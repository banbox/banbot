---
title: "Options and Bonds"
---

banbot can simulate listed options and cash bonds in **back-tests**: premium and short margin, expiry settlement, accrued interest and coupons are handled by the account ledger from the instrument's rules. **Live trading and real-time dry-run (`env: prod`, `env: test`, `env: dry_run`) support single-leg options and bonds** with the same accounting; multi-leg orders, portfolio margin and inverse options are not supported. This page states what works, what is refused, and how to configure it. See [Trading Rules](./trading_rules.md) for instrument rules in general and [Multi-Market Configuration](./multi_market.md) for how markets are written.

## Support Matrix

| Capability | Back-test | Live / real-time dry-run |
| --- | --- | --- |
| Buying options (single leg) | Supported: the premium is paid in full, no margin | Supported |
| Writing options (single-leg short) | Supported: needs a margin model and the underlying price | Supported: margin admission before the order; without a margin model it is refused with `no_margin_model` |
| Cash settlement of options at expiry | Supported | Supported (scheduled locally, or taken from the venue's report) |
| Physically delivered options | Auto-closed at expiry or exercised into the underlying (see below) | Local expiry events support auto-close and exercise; a delivery at expiry that the venue carried out is proven from its snapshot (underlying position change plus the strike in cash), so set `exercise_policy: exercise` live; early exercise or assignment is not explained from a snapshot and reconciliation freezes with a typed error |
| Multi-leg orders, portfolio margin | Not supported | Not supported |
| Inverse (coin-margined) options | Not supported | Not supported |
| Buying and selling bonds (clean price + accrued interest) | Supported; needs stored bond terms | Supported: the trade cash includes accrued interest (counted to the T+N settlement date, which needs a trading calendar); with `quote_mode: dirty` the cost is net of the accrued |
| Bond coupons and redemption | Supported | Supported: declared at the record date, paid at the pay date, redeemed at par at maturity |
| Short selling bonds | Depends on the rule profile (not allowed by `bond`) | Same |

### Options and Bonds Live

- **Attribution**: when several strategies hold one contract, each event is split over the holding lots by quantity, each side rounded once, the leftover money units go to the largest remainders, and what cannot be explained goes to the unassigned balance. Closing events (expiry close, redemption, exercise) are exact per lot. A coupon is declared to the record-date holders and paid to them at the pay date.
- **Venue fact wins**: when the venue settles by itself, the account books the event before reconciling, under the same deterministic event id as the local schedule, with the amount the venue's snapshot proves; the scheduled local event arriving later is recognised as done and never double counted, and a local event that came first makes the venue's report need no explanation. Explained: a coupon the venue paid (a payment date after the last rolled day that is not booked yet, matching positions x coupon per unit exactly), a bond redemption (with its final coupon), the expiry of a cash-settled option (worthless, or an intrinsic value the cash restores to a whole tick), the expiry of a physically delivered option (worthless, or the underlying position change matching the strike in cash; the venue reports no fixing, so the underlying's last quote stands in for it, else one tick in the money). Not explained (the account freezes at reconciliation with a typed cash/position mismatch): early exercise or assignment, a merely reduced quantity, several options netting into one amount, any cash the above does not match.
- **Restart**: event ids are deterministic and booking is idempotent; after a restart unpaid coupon receivables are scheduled again by pay date, and expiries or coupons that fell in the downtime are reconciled by the rules above.
- **Underlying**: an option's underlying is resolved from the venue market's `underlying` on the same venue; when the venue does not list it the option is refused with a typed error.
- **Not verified against a real broker**: the margin formula, fees and accrual conventions are verified on a fixture venue only.

Live still refuses multi-leg orders, portfolio margin and inverse options, and the cases below (typed `*ledger.UnsupportedError` or an explicit error; the full text of an `UnsupportedError` is `execution: <feature> is not supported (<instrument>)`, the table gives the feature part):

| Case | Error text |
| --- | --- |
| An option whose underlying cannot be resolved | `option without a resolved underlying instrument` |
| A T+N bond without a trading calendar | `the trading calendar of a bond settling on T+N is unknown` (`ErrCalendarUnknown`) |
| Physical delivery of a futures contract (the ledger settles contracts in cash) | `physical delivery of a contract (the ledger settles contracts in cash)` |
| An instrument settled in another currency than the account | `instrument settled in X on an account whose settlement currency is Y` |
| An instrument whose market has no trading venue (`broker`) | `market <label> has no broker: <symbol> can only be researched and backtested` |

See [Live Trading](./live_trading.md) for the full list of live capabilities.

## Options

### Rules

Option rules live in the `kind: option` entry of a profile. The built-in profiles `crypto` and `us_stock` carry option rules:

| Item | `us_stock` | `crypto` |
| --- | --- | --- |
| Short selling | Allowed | Allowed |
| Quantity step | 1 contract, any lot | From the venue |
| Long margin | None, the premium is paid in full (`margin.mode: rate`, `rate: 1`) | Same |
| Short margin model `margin.option` | `{rate: 0.2, floor: 0.1}` | `{rate: 0.2, floor: 0.1}` |
| Commission | 0.65 per contract, minimum 1.00 per order; plus the per-contract FINRA TAF (see [Trading Rules](./trading_rules.md)) | Rate 0.0003 (taker and maker) |
| Physical delivery at expiry `settlement.exercise_policy` | `auto_close` | Not set (same as `auto_close`) |

The contract multiplier, tick size, exercise style (European / American), delivery, strike, expiry and underlying come from the venue's instrument data, not from the profile.

Crypto option quantities, positions and prices are per unit of the underlying (the quantity of a BTC option is a number of BTC), with a contract multiplier of 1. Balance queries of a Binance options account are not supported yet, so it cannot be traded live or health-checked. Binance DOGE and XRP option klines downloaded by earlier versions use other units; delete and download them again.

:::caution[These numbers are approximations]
The 20% / 10% of `margin.option` come from the uncovered margin formula of US equity options and approximate what a broker really requires; for crypto options they are only a conservative placeholder, since exchanges margin options by portfolio or by their own schedules. The `us_stock` option commission is one broker's default rate and the `crypto` option commission is marked UNVERIFIED in the profile; neither is an exchange rule. Margin amounts and fee rates the venue itself reports win over these defaults. Back-test results obtained with these numbers must not be read as real margin usage and cost.
:::

### Premium and Margin

- **Buying**: the premium (price × quantity × contract multiplier) and the fees are paid in full; no margin is held.
- **Writing**: the margin per underlying unit is

  `premium + max(rate × underlying price − out-of-the-money amount, floor × base)`

  where the base is the underlying price for a call and the strike for a put. When the venue reports a margin amount per contract, the venue's amount is used.
- Without a venue amount and without `margin.option` in the profile, a short order is rejected with `no_margin_model`; it is never admitted with zero margin.
- With a model but no underlying price, a short order is rejected with `underlying_unavailable`. The underlying needs market data in the same back-test.

Rejections reach the strategy as `EvtOrderRejected` events, with the codes above in `evt.Reject.Reason`.

### Expiry and Exercise

| Delivery | What the ledger does at expiry |
| --- | --- |
| Cash (or unknown delivery) | Settles the intrinsic value at the underlying's price at expiry; the position is closed |
| Physical, `exercise_policy: auto_close` (default) | No delivery: the position is closed at the option's last price at expiry |
| Physical, `exercise_policy: exercise` | Exercised into the underlying: the option leg is closed at its intrinsic value, the underlying leg is opened at the strike. The underlying must be registered in the same account, be a fully paid instrument and settle in the same currency; when the assigned side has to sell the underlying short, the underlying's rules must allow short selling. When exercise cannot be carried out, the position is closed instead |

- When the ledger settles a position, the strategy's open orders are closed with it: a cash-settled expiry at the intrinsic value per unit with exit tag `expiry`; the auto-close of a physically delivered option at the option's last price with tag `expiry`; an exercise closes the option leg at its intrinsic value with tag `exercise` (the underlying leg exists in the account ledger only); a bond maturity at the redemption price (per 100 of face) with tag `redeem`.
- The strategy API has no early exercise: an American option is valued by its payoff at expiry and can only be closed before that.
- `exercise_policy` is profile data; among the built-in profiles only `us_stock` sets it explicitly (`auto_close`).

### Configuration Example

An option market is declared with `type: option` (or `kind: option`) and names a profile that carries option rules:

```yaml
markets:
  crypto:                # the market of the underlying
    data: deribit
    type: spot
  crypto_option:
    data: deribit        # data venue only: research and back-test
    profile: crypto      # required when the label is not a built-in profile name
    type: option
base_currency: USD
wallet_amounts: {USD: 100000}
stake_amount: 1000
run_timeframes: [1h]
run_policy:
  - name: Demo
    markets: [crypto_option]
```

The option contracts are named with `pairs` or a universe.

### Underlying

The underlying of an option must be in the instrument master: the underlying id the venue gives is resolved to an instrument of the master (`underlying_sid`). When it cannot be resolved, the back-test ledger fails to register the option with `option underlying "X" is not in the instrument catalog`. The underlying therefore has to belong to a configured market too (`crypto` in the example above).

### Selecting Contracts: `option_chain`

The built-in universe producer `option_chain` yields the option chain of an underlying at the refresh time: only contracts listed and not yet expired at that time.

```yaml
universe:
  producer: option_chain
  args:
    underlying: AAPL
    min_days: 7          # expiry at least 7 days after the refresh time
    max_days: 45         # expiry at most 45 days after the refresh time
    moneyness_low: 0.9   # range of strike / underlying price
    moneyness_high: 1.1
    right: call          # optional: call or put
```

| Argument | Meaning |
| --- | --- |
| `underlying` | Name of the underlying instrument, required |
| `min_days` / `max_days` | Range of days from the refresh time to expiry |
| `strike_low` / `strike_high` | Strike range |
| `moneyness_low` / `moneyness_high` | Range of strike / underlying price. The underlying price is the close of its last bar that closed before the refresh time |
| `right` | `call` or `put` |
| `tf` | Bar timeframe the underlying price is read from, `1d` by default |

`underlying` is resolved inside the market the universe belongs to, so `option_chain` only fits a market that lists both the underlying and its options (the market must not filter the underlying out with `kind: option`); otherwise name the contracts with `pairs`, or query the chain in the strategy with `s.Facts().OptionChain`. `min_days`, `max_days`, `strike_*` and `moneyness_*` must be non-negative numbers, an upper bound must not be below its lower bound and `right` must be `call` or `put`; otherwise the configuration is rejected. A moneyness window without a bar of the underlying fails with `option_chain: no 1d bar of X before ... to place the moneyness window`. See [Universe](./universe.md) for the rest of the universe syntax.

### Strategy API

Orders are placed like on any other instrument, with `Enter` / `Exit`. The terms and analytics of the option are read through `s.Facts().Option()`:

```go
OnBar: func(s *strat.StratJob) {
	opt, ok := s.Facts().Option()
	if !ok {
		return // the instrument is not an option
	}
	now := s.Env.TimeStop
	spot := 100.0 // underlying price, taken by the strategy from the underlying's market data
	price := s.Env.Close.Get(0)
	// implied volatility from the option price, then the Greeks; r is the continuous risk-free rate, q the dividend yield
	iv, err := opt.ImpliedVol(price, spot, 0.03, 0, now)
	if err != nil {
		return
	}
	greeks := opt.Greeks(spot, iv, 0.03, 0, now)
	if opt.Years(now) > 7.0/365 && greeks.Delta < 0.3 && s.Orders().Count(strat.Long) == 0 {
		_ = s.Enter(strat.Long, strat.Tag("low_delta"))
	}
},
```

| API | Meaning |
| --- | --- |
| `s.Facts().Option()` | Returns `OptionFacts`: `Instrument`, `Underlying`, `Right`, `Strike`, `ExpiryMS`, `Multiplier`, `Exercise`, `Delivery` |
| `Years(atMS)` | Years to expiry (ACT/365) |
| `Intrinsic(spot)` | Intrinsic value per underlying unit |
| `Price(spot, vol, r, q, atMS)` | Black-Scholes-Merton price per underlying unit; multiply by `Multiplier` for the premium of one contract |
| `Greeks(spot, vol, r, q, atMS)` | `Delta`, `Gamma`, `Vega`, `Theta`, `Rho` |
| `ImpliedVol(price, spot, r, q, atMS)` | Implied volatility; an error when the price is outside the no-arbitrage bounds or the option has expired |
| `s.Facts().OptionChain(catalog.OptionChainQuery{...})` | The option chain at the current time, by default of the job's instrument (or of the underlying of the job's option) |

`Vega` and `Rho` are per 1.00 (100 volatility points / 100 percentage points), `Theta` is per year.

## Bonds

### Rules

| Item | `bond` profile | `asset: bond` in the `cn_stock` profile |
| --- | --- | --- |
| Scope | Cash bonds traded through a broker (government and corporate) | Bonds listed on the Shanghai and Shenzhen exchanges (incl. convertibles) |
| Quote | Percent of face value | Same |
| Contract multiplier | 0.01 (when the quantity counts face value) | Profile default |
| Accrued interest `settlement.accrued` | `true`: quoted clean, the buyer pays accrued interest on top | `true` |
| Sell lock | T+0 | T+0 |
| Short selling | Not allowed | Profile default |
| Quantity | Step 1, any lot | 10 units per lot, tick 0.001 |
| Cash settlement | T+1, sale proceeds can fund purchases at once | Profile default |
| Margin | Fully paid (`margin.mode: cash`) | Profile default |
| Commission | 0.00002 of trade value, minimum 5 per order | 0.00005 of trade value, no minimum; no stamp duty or transfer fee |

:::caution[These numbers are approximations]
The commission of the `bond` profile is one broker's default rate for US Treasuries (applied to trade value), and corporate bonds cost more; "the quantity counts face value, multiplier 0.01" is an unverified convention, and a venue that counts bonds has to report its own multiplier in the instrument data. The bond commission, lot size and tick of `cn_stock` are marked UNVERIFIED in the profile as well. Check them against your own broker and market before use.
:::

### Quoting, Quantity and Accrued Interest

- **Price** is the price per 100 of face value (percent of face).
- **Quantity unit** comes from the `qty_unit` of the bond terms:

| `qty_unit` | What the quantity counts | Contract multiplier |
| --- | --- | --- |
| `face` | Units of face value | 0.01 |
| `bonds` | Number of bonds | Face value / 100 |

  It is empty when the source does not state it; the profile's face-value convention then applies.
- **Clean-price trading** (`settlement.accrued: true`): the cash paid for a purchase = clean price × quantity × multiplier + accrued interest + fees. Accrued interest is counted to the settlement date, is carried with the position, and is returned pro rata on a sale.
- **Account value**: position value and unrealized profit are at the clean price, accrued interest is reported separately, and the account equity includes it.
- **Day count** comes from the bond terms: ACT/ACT, ACT/365, ACT/360 and the 30/360 family. Zero-coupon and discount bonds have no accrued interest.

### Coupons and Maturity

The back-test ledger schedules the cash flows from the bond terms:

- **Coupon**: cash arrives on the pay date. Income = coupon − the accrued interest paid at purchase. The coupon is attributed by quantity to the income of the open orders holding the bond.
- **Redemption**: at maturity the bond is redeemed at 100 of face; accrued interest not yet recovered is deducted from realized profit. Redemption is settled in the account ledger only; a strategy should close the position itself before maturity.

### Bond Terms

Face value, coupon rate, payment frequency, issue date, maturity, day count and quantity unit of a bond are stored in the series `bond_info`, one row per bond. The back-test ledger reads it when it registers the bond; without terms, orders on that bond fail with `bond terms of X are not stored: sync the bond_info series first`. The terms come from a data venue that serves bond reference data and are synced with `bot series ref-sync --bonds`: for every market whose data venue serves bond reference data it writes the terms of all bond instruments in the catalog into `bond_info` (the venue symbol is the instrument `Symbol`; an unknown bond fails only its own item; bonds synced within 20 hours are skipped, `--force` asks again). Library users may call `refdata.SyncBondInfo` directly.

Bond bars are stored in the `bar_bond_{timeframe}` tables: besides OHLCV they carry `amount`, `pre_close`, `limit_up`, `limit_down`, and the optional `yield` (yield to maturity quoted by the market at the close, decimal) and `accrued` (accrued interest per 100 of face); they are NULL when the source does not publish them, and price adjustment never scales these two columns.

### Configuration Example

```yaml
markets:
  us_bond:
    data: ustreasury
    profile: bond
    asset: bond
    universe: {symbols: [91282CJZ5]}   # a symbol as the data venue lists it
base_currency: USD
wallet_amounts: {USD: 1000000}
stake_amount: 100000
run_timeframes: [1d]
run_policy:
  - name: Demo
    markets: [us_bond]
```

The market names no `broker`, so it can only be researched and back-tested. The session of the `bond` profile is continuous trading in the `America/New_York` time zone; see [Calendars and Sessions](./calendar_sessions.md).

### Strategy API

```go
OnBar: func(s *strat.StratJob) {
	bond, ok, err := s.Facts().Bond()
	if err != nil || !ok {
		return // not a bond, or its terms are not stored yet
	}
	now := s.Env.TimeStop
	clean := s.Env.Close.Get(0) // clean price per 100 of face
	ytm, err := bond.Yield(clean, now)
	if err != nil {
		return
	}
	if ytm > 0.045 && bond.ModifiedDuration(ytm, now) < 8 && s.Orders().Count(strat.Long) == 0 {
		_ = s.Enter(strat.Long, strat.Tag("high_yield"))
	}
},
```

| API | Meaning |
| --- | --- |
| `s.Facts().Bond()` | Returns a `*strat.BondView`; `ok` is `false` when the instrument is not a bond or its terms are not stored |
| `AccruedPct(atMS)` | Accrued interest per 100 of face |
| `Yield(clean, atMS)` | Yield to maturity of a clean price (decimal, compounded at the coupon frequency) |
| `CleanPrice(yield, atMS)` | Clean price for a yield |
| `ModifiedDuration(yield, atMS)` / `Convexity(yield, atMS)` | Modified duration and convexity |
| `YearsToMaturity(atMS)` | Years to maturity (ACT/365) |
| `CarryPct(atMS, days)` | Interest earned by holding for a number of calendar days (per 100 of face): the accrual of the period plus the coupons paid in it |
| `s.Facts().YieldCurve(ins, atMS)` | Reads a yield curve; `curve.AtTenor("7Y")` and `curve.At(years)` interpolate linearly between tenors |

A yield curve is the series of the custom instrument `refdata.YieldCurveInstrument(source, curve, currency)` and is synced with `bot series ref-sync --curves ustreasury:par:USD`.

## Pricing Functions

The `pricing` package provides the pure functions behind the APIs above; a strategy can call them directly:

| Topic | Functions |
| --- | --- |
| European options | `BSM`, `Black76`, `BSMGreeks`, `Black76Greeks`, `ImpliedVolBSM`, `ImpliedVolBlack76`, `Intrinsic` |
| Bonds | Accrued interest, clean price and yield conversion, duration and convexity of `Bond`; discount bills `BillPriceFromDiscount`, `BillYieldFromPrice`, `BillEquivalentYield` |
| Yield curves | `NewCurve`, `Curve.At`, `Curve.AtTenor`, `BondSpread`, `ParseTenor` |
| Day count | `ParseDayCount`, `DaysBetween`, `YearFraction` |

Scope limits: coupon schedules are regular and generated backwards from maturity, without odd first or last coupons; floating-rate, inflation-linked, callable and convertible bonds are not priced; options have European closed-form prices only, with no American option pricing and no volatility surface.

## Limits

- The terms of options and bonds come from the data venue's instrument data; a term the venue does not provide (exercise style, delivery, `qty_unit`) is treated as unknown and not assumed.
- An option back-test needs the bars of the option contracts themselves and of the underlying; the framework does not synthesize option prices from a pricing model.
- The factor engine supports explicitly declared cash European options (`valuation: cash_european_option`) only in historical event replay (`trade --dry-run`); weight replay rejects them with `runner: cash options require Events paper accounting; Weights and live Trade unsupported`, and factor live rejects them with `runner: live cash options require a venue-specific exercise and settlement adapter`. See [Shared Account and Hub](./execution.md) for how to run it.
