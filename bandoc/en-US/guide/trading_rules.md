---
title: "Trading Rules"
---

Order rules differ widely between markets: A-shares are T+1, trade in lots of 100 shares and have price limits and stamp duty; US stocks can be bought one share at a time; futures trade in contracts and tell positions opened today from older ones. banbot turns these differences into data: every instrument resolves to a rule set that answers quantity rounding, short selling, sellable quantity, fees and margin, so strategy code needs no market branches. This page describes the embedded rule profiles, how rules are layered, how rejected orders are reported, and what can be adjusted.

## Where rules come from

The rule set of an instrument is made of two parts:

- **The rule profile**: the default rules of a market (YAML, embedded in the program). A market selects it with `markets.<label>.profile`, which may be omitted when the label itself is a profile name, see [Multi-Market Configuration](./multi_market.md).
- **Instrument facts**: the values the data venue reports in the instrument metadata, such as the board lot, the tick, the contract multiplier, the price-limit band of the board, the margin rate and the fee table. They are stored with the instrument master.

A profile is only a fallback: a fact the venue reports wins over the profile default. Some of the embedded values are common broker defaults rather than exchange rules (commissions above all) and should be checked against your own broker.

## Embedded profiles

| Profile | For | Time zone | Sell lock | Short selling | Price limit | Margin | Position mode |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `crypto` | Crypto spot, perpetuals, dated contracts, options | UTC | T+0 | Not on spot; yes on contracts and options | None | Spot fully paid; contracts `leverage` (caller's choice) | Net |
| `us_stock` | US stocks and ETFs (cash account) | America/New_York | T+0 | No | None | Fully paid | Net |
| `hk_stock` | Hong Kong stocks and ETFs | Asia/Hong_Kong | T+0 | No | None | Fully paid | Net |
| `cn_stock` | A-shares, ETFs, exchange-traded bonds | Asia/Shanghai | T+1 (exchange-traded bonds T+0) | No | No fills at a locked limit | Fully paid | Net |
| `cn_future` | China commodity and financial futures | Asia/Shanghai | T+0 | Yes | No fills at a locked limit (limit prices in the data, or, when the venue reports a limit percentage and the row carries `pre_settle`, derived as `pre_settle x (1 +/- percentage)`) | Fixed margin rate 12%, maintenance margin = initial (liquidated when equity falls below the margin in use) | Hedge |
| `us_future` | US futures | America/Chicago | T+0 | Yes | No fills at a locked limit when the data carries limit prices (US futures have no limit-percentage data, so without a price column it never triggers) | Fixed margin rate 10%, maintenance margin only from venue facts (no data, no liquidation) | Net |
| `forex` | Margin FX and CFDs | America/New_York | T+0 | Yes | None | Fixed margin rate 3.33% (CFDs 5%) | Net |
| `bond` | Cash bonds through a broker | America/New_York | T+0 | No | None | Fully paid | Net |

### Quantity and price

| Profile | Buy quantity | Selling odd lots | Tick |
| --- | --- | --- | --- |
| `crypto` | The venue's quantity step, minimum quantity and minimum notional | By quantity step | From the venue |
| `us_stock` | Any whole number of shares (step 1) | By quantity step | 0.0001 below USD 1, 0.01 at USD 1 and above |
| `hk_stock` | The board lot comes from the venue; without it orders are only rounded to whole shares | An odd remainder only when the whole sellable balance is sold at once | Stocks, tiered (after phase 2 on 2026-08-03): 0.001 below 0.25, 0.005 below 10, 0.01 below 20, 0.02 below 50, 0.05 below 100, 0.1 below 200, 0.2 below 500, 0.5 below 1000, 1 below 2000, 2 below 5000, 5 above. ETFs use the Part D table: 0.001 below 1, 0.002 below 5, 0.005 below 10, 0.01 below 20, 0.02 below 100, 0.05 below 200, 0.1 below 500, 0.2 below 1000, 0.5 below 2000, 1 above |
| `cn_stock` | Multiples of 100 shares (the minimum and increment of boards such as STAR and the Beijing exchange come from the venue) | An odd remainder only when the whole sellable balance is sold at once | 0.01; ETFs 0.001; exchange-traded bonds 10 units per lot, 0.001 |
| `cn_future` | From 1 lot, whole lots | Not allowed | From the venue |
| `us_future` | From 1 contract, whole contracts | Not allowed | From the venue |
| `forex` | The venue's quantity step | By quantity step | From the venue |
| `bond` | Step 1 (units of face value; prices are percent of par, multiplier 0.01) | By quantity step | From the venue |

### Fees

Fees are computed per fill from components, each with its own basis, side, per-order minimum and cap, and effective dates. The table lists the profile defaults.

| Profile | Components |
| --- | --- |
| `crypto` | Spot commission: taker 0.1%, maker 0.1%, booked in the quote currency. Perpetuals and dated contracts: taker 0.05%, maker 0.02%; default leverage 1, maximum leverage 20, maintenance margin 0.5%; perpetuals pay funding. Options: 0.03% |
| `us_stock` | Commission: USD 0.005 per share, minimum USD 1 per order, capped at 1% of trade value. SEC fee (sells only, on value): 0.00278% from 2024-05-22, 0 from 2025-05-14, 0.00206% from 2026-04-04. FINRA TAF (sells only, per share): USD 0.000166 per share, capped at USD 8.30 per trade; USD 0.000195 and USD 9.79 from 2026-01-01; paused (0) from 2026-10-01 to 2026-12-31 and back on 2027-01-01. Options: commission USD 0.65 per contract, minimum USD 1 per order; TAF USD 0.00279 per contract (0.00329 from 2026-01-01, paused the same way), no per-trade cap |
| `hk_stock` | Commission 0.03%, minimum HKD 3 per order. Stamp duty (both sides, rounded up to the dollar): 0.1% (0.13% from 2021-08-01 to 2023-11-16), none for ETFs. Trading fee 0.00565% (from 2023-01-01). SFC levy 0.0027%. AFRC levy 0.00015% (from 2022-01-01). Settlement fee 0.0042% (from 2025-06-30; 0.002% with a minimum of HKD 2 and a maximum of HKD 100 before) |
| `cn_stock` | Commission 0.025%, minimum CNY 5 per order. Stamp duty (sells only) 0.05% (0.1% before 2023-08-28). Transfer fee (both sides) 0.001% (0.002% before 2022-04-29). ETFs pay no stamp duty or transfer fee; exchange-traded bonds pay 0.005% commission without a minimum and no stamp duty or transfer fee |
| `cn_future` | Commission: 0.01% of value (same on open and close). Product examples: `IF`/`IH` multiplier 300, `IC`/`IM` multiplier 200, 0.0023%, close-today 0.023%; `rb` multiplier 10, 0.01% |
| `us_future` | Per contract: commission USD 0.85, exchange fee USD 1.38, NFA fee USD 0.02 (USD 0.01 from 2026-07-01 to 2027-06-30). Micro equity index futures (`MES`/`MNQ`/`M2K`/`MYM`): commission USD 0.25, exchange fee USD 0.35 |
| `forex` | No commission component (spread pricing); overnight swap. CFDs also get cash adjustments on ex-dates |
| `bond` | Commission: 0.002% of value, minimum USD 5 per order; the buyer pays accrued interest on top |

Example: at the current `cn_stock` rates, buying 100 shares at CNY 1500 (CNY 150000 of value) costs 37.50 commission + 1.50 transfer fee = CNY 39.00; selling at the same price adds 75.00 stamp duty, CNY 114.00 in total.

Per-order minimums and caps are charged once per order: partial fills are charged up to what the whole order owes. Dated rates are picked by fill time, so a backtest that spans a rate change uses different rates before and after. Fees are dated; lots, step sizes and minimum quantity/notional follow the stored versions of the instrument (see "Historical rule versions"); tick ladders, T+N and settlement cycles have no history.

### Settlement and positions

| Profile | Cash settlement | Other |
| --- | --- | --- |
| `crypto` | T+0 | Perpetuals pay funding |
| `us_stock` | T+1; proceeds can buy again on the same day | Dividends; orders are not accepted in pre-market, after-hours and night sessions by default |
| `hk_stock` | T+2; proceeds can buy again on the same day | Dividends; orders are not accepted in pre-market, after-hours and night sessions by default |
| `cn_stock` | Withdrawable on T+1; proceeds can buy again on the same day | Dividends; the opening and closing call auctions are in auction mode |
| `cn_future` | T+0, marked to market daily | The fallback close mode is one close flag (the order in which today's and older positions are consumed is unknown); exchanges that need a close-today instruction are reported by the venue |
| `us_future` | T+0, marked to market daily | |
| `forex` | T+0 | Overnight swap |
| `bond` | T+1 | Accrued interest |

Corporate actions (dividends, splits) and price adjustment are covered in [Corporate Actions](./corp_actions.md) and [Price Adjustment](./adjustment.md), futures rolls in [Continuous Futures](./continuous_futures.md), option margin, exercise and bond coupons in [Options and Bonds](./options_bonds.md).

## How rules are layered

The rule set of an instrument is merged in this order, later layers overriding earlier ones:

1. the profile's `default`;
2. class rules: matched by `asset`, `scope` (the listing exchange), `kind` and `inverse`; the more fields a rule matches the later it applies;
3. product rules: matched by `product` (the product root in the exchange's spelling, e.g. `IF`, `rb`);
4. the instrument facts the venue reports (lot, tick, T+N, short selling, price limit, close mode, settlement cycle, fees, margin, multiplier);
5. instrument rules: matched by `symbol`;

**Old option data is not detected at start, check it yourself**: before banexg v1.0.3, on venues that count option quantities in contracts (OKX among them), the account ledger recorded quantity, step and amounts per contract while the stored contract size was 1, so old and new records cannot be told apart reliably. If you traded options with a real account on such a venue with an older version (the account store holds option orders or positions of that venue, closed ones of a still-listed contract included), follow steps 1-3 above (cancel orders, close at the venue, remove the account store) before the first start of the new version. Symptoms: the ledger's quantity of an option is a whole multiple (e.g. 100x) of what the venue shows, or the account is frozen for a cash difference. Backtests, simulated accounts and accounts that never traded options need nothing.
6. the market's class patch (`markets.<label>.rules.class`);
7. the instrument's own rule patch (`rule_overrides` of the instrument master);
8. the market's patch for the symbol (`markets.<label>.rules.symbols.<symbol>`).

Layers 6 to 8 are patch layers; backtests, `s.Facts().Rules()` and Hub execution (the shared account of live trading and `dry_run`) use the same order.

Merge details:

- Mappings merge key by key: write only the keys you change.
- `fees` merge by component `name`: one field of one component can be changed; `disabled: true` removes an inherited component.
- Lists such as `ticks`, `tiers`, `schedule` and `offsets` are replaced as a whole.
- A fee component reported by the venue takes the place of the profile component of the same type; components of other types stay. When the venue reports the exchange fee, for instance, the broker commission and the taxes of the profile are still charged.
- Maker/taker rates reported by the venue replace the whole pricing of the commission component. The rates of a crypto venue can be configured under `venues.<venue id>.fees` (see [Configuration](./configuration.md)).
- Unknown keys and unknown enum values are errors at load time, never ignored.

## The rules a strategy sees

`s.Facts().Rules()` returns the read-only essentials of the instrument's rule set. A strategy may adapt to them; sizing, rounding and admission are done by the framework:

| Field | Meaning |
| --- | --- |
| `Known` | Whether the instrument has a rule set; when `false` the other fields are neutral values |
| `ShortAllowed` | Whether a short position may be opened |
| `SellLockDays` | The N of T+N: a quantity bought is sellable N trading days later, 0 = the same day |
| `Lot`, `QtyStep`, `MinQty`, `MinNotional`, `Tick` | The quantity and price grid |
| `Multiplier`, `Inverse`, `Fractional` | Contract multiplier, inverse contract, fractional quantities |
| `AdjustableLeverage`, `MaxLeverage` | Whether leverage is the caller's choice; the maximum leverage (0 = unknown) |
| `PriceLimit`, `LimitUpPct`, `LimitDownPct` | Whether a daily limit locks the price; the regular band (0 = unknown) |

Amounts of crypto spot and linear contracts (also on venues trading whole contracts such as OKX, Gate or MEXC) are base-asset units with `Multiplier` 1 (the `contract_size` of an explicitly declared instrument); inverse contracts count contracts and lot-quoted futures count lots.

If you traded linear contracts live before this release on a venue whose contract size is not 1 (OKX, Gate, MEXC, HTX, KuCoin and others): older versions applied the contract size twice, so the quantity sent was 1/contract size times the intended one (tens to thousands of times too large for BTC and ETH, too small where the size is above 1), and the books were recorded the same way. The new version refuses such an account store (also one holding only unfilled targets or pending entries):

1. stop the robots and the Hub;
2. at the venue, cancel all open orders (including conditional ones), close positions by the quantity the venue shows, and check profit and fees against the venue statement;
3. remove the account store: for a Hub account the whole directory `<data dir>/execution/<the directory named by the error>/`, for an embedded account the file named by the error. Strategy capital attribution goes with it: declare capital again from the actual balance;
4. if the configuration declares `execution.instruments`, set `contract_size` of linear contracts to `1`;
5. upgrade the Hub and all robots together, then start and check the quantity at the venue with a small amount first.

Order amounts are base-currency amounts that the framework converts to a quantity through the FX rate, the multiplier, the margin and the lot; the minimum order is whatever the rule set says, and there is no global minimum amount. The sellable quantity is read from `s.Facts().Exposure()`: `Long.Sellable` already excludes the T+N lock and the quantity reserved by working orders. See [Strategies that run on every market](./strat_custom.md#multi_market).

## Rejected orders

An entry or exit the rules forbid does not make `Enter`/`Exit` return an error (only a malformed request does). It is delivered to `TradeStrat.OnEvent` as a `strat.EvtOrderRejected` event and counted by reason; the `rejectCounts` of a backtest report gives the count per reason (see [Reports](./reports.md)). A warm-up places no orders, so nothing is rejected there.

```go
OnEvent: func(s *strat.StratJob, evt *strat.Event) {
	if evt.Kind != strat.EvtOrderRejected {
		return
	}
	rej := evt.Reject
	// rej.Reason is the code; rej.Enter is true for a refused entry, false for a refused exit
	log.Warn("order rejected", zap.String("reason", rej.Reason), zap.Bool("enter", rej.Enter),
		zap.String("tag", rej.Tag), zap.Float64("qty", rej.Qty), zap.Float64("price", rej.Price))
},
```

Fields of `evt.Reject`: `Reason`, `Enter`, `Short`, `Tag`, `OrderID` (0 when the request was refused before an order existed), `Cost` (a base-currency amount), `Qty`, `Price`, `Msg`.

The codes are a closed list (the 11 reasons of the rule set plus the codes of conversion, funds, ledger admission and contract rolls); their meanings are in [Reports · Rejection counts](./reports.md#rejects), which is also the only description of the keys of `rejectCounts`. Typical cases: `no_short` (selling to open spot or a stock in a cash account), `not_sellable` (selling an A-share on the day it was bought), `below_lot` (the stake cannot buy 100 shares), `below_min_notional` (the minimum notional of a crypto venue), `suspended` (the suspended status of the day in the data).

The rule checks are run by the account ledger in backtests and by Hub admission in `dry_run` (short selling, lots, sellable quantity and so on; paper fills in `dry_run` use the same session, auction, price-limit and suspension guards as backtests, see the [paper trading capability matrix](./paper_matrix.md)). A real account has no local ledger: `Enter` still checks short selling against the rule set, and for the rest the venue's own answer is authoritative. A rejected exit is not retried automatically: write exits as conditions on state (e.g. "close while the fast average is below the slow one and a long is open") so the next bar tries again; the part of an A-share position locked by T+1 is thereby sold on the next day.

## Adjusting rules

The embedded values do not necessarily match your broker and account. The available means are listed from the widest to the narrowest scope.

### Select another embedded profile

`markets.<label>.profile` accepts embedded profile names only (`bond`, `cn_future`, `cn_stock`, `crypto`, `forex`, `hk_stock`, `us_future`, `us_stock`); any other name fails with `unknown rule profile` when the configuration loads. The configuration file has no key that loads a custom profile YAML; to change a few values use `markets.<label>.rules` from the next section.

### Override rules in the configuration: `markets.<label>.rules`

`rules` gives a market rule patches. A patch is written like a `set` of a profile (`tradability`, `sizing`, `fees`, `margin`, `settlement`, `position`, `multiplier`); write only the keys you change:

```yaml
markets:
  cn_stock:
    data: tushare
    rules:
      class: {sizing: {lot: 200}}                              # every instrument of the market
      symbols:
        "600519": {tradability: {short_allowed: true}}         # this instrument only, wins over class
```

- `class`: a patch for every instrument of the market.
- `symbols`: maps an instrument symbol (as the venue lists it, the spelling of `match.symbol` in a profile rule; case sensitive) to its patch; each patch must be non-empty.
- Precedence: profile and venue facts < `class` < the instrument master's `rule_overrides` < `symbols`.
- Backtests, `s.Facts().Rules()` and Hub execution use the same rules: a Hub robot sends the merged patch with the instrument's market information and the host re-derives the instrument from the same patch.
- An unknown rule key or invalid value in a patch, a key under `rules` other than `class`/`symbols`, and an empty symbol patch all fail when the configuration loads.

### Let venue facts apply

Facts reported by the venue win over the profile, so the most direct way is to use a venue that reports them and keep the instrument master in sync. The maker/taker rates of a crypto venue are configured under `venues.<venue id>.fees`:

```yaml
venues:
  binance:
    fees:
      linear: {taker: 0.0004, maker: 0.0002}
```

Instruments with adjustable leverage (`s.Facts().Rules().AdjustableLeverage`) use the root `leverage` or `strat.Leverage`; all others ignore leverage settings.

### A rule patch for one instrument

The `rule_overrides` column of the instrument master holds the instrument's own rule patch. It sits above every other rule layer and is kept when the venue is synced. The content is a YAML or JSON rule body, written like a `set` of a profile, for example a lot of 200 shares and no stamp duty:

```yaml
{sizing: {lot: 200}, fees: [{name: stamp_duty, disabled: true}]}
```

Limits:

- banbot provides no command or screen that writes `rule_overrides`; it is a stored field of the instrument master. To override from the configuration use `markets.<label>.rules` above.
- It applies where rules are resolved through the instrument catalog: `s.Facts().Rules()` and the account ledger of backtests. The Hub execution path derives instrument rules from the venue metadata and the embedded profile and applies only `markets.<label>.rules` of the configuration, not this stored column.
- An unknown key in the patch makes the rule set of that instrument fail to resolve.

### Overlaying a profile in an embedding program

A Go program that uses banbot as a library and assembles the runtime itself can give the instrument catalog a resolver loaded with user YAML. The YAML takes two forms.

A document with the **same name** as an embedded profile is an overlay: its `default` merges over the existing default and its `rules` are appended after the existing rules (the later rule wins at equal specificity).

```yaml
# Overlay of the embedded cn_stock: broker commission 0.01% without a minimum; one instrument set on its own
name: cn_stock
default:
  fees:
    - {name: commission, rate: 0.0001, min: 0}
rules:
  - match: {symbol: 600519.SH}
    set:
      sizing:
        lot: 100
        tick: 0.01
      tradability:
        limit_up_pct: 0.1
        limit_down_pct: 0.1
```

With `extends` the document defines a **new** profile as a copy of the base profile plus its own content:

```yaml
# Derived from us_stock: a Regulation T margin account that may sell short, zero commission
name: us_margin
extends: us_stock
default:
  tradability:
    short_allowed: true
  margin:
    mode: rate
    rate: 0.5
  fees:
    - {name: commission, rate: 0, min: 0}
```

Loading it (`profile` is `github.com/banbox/banbot/market/rule/profile`, the only package that decodes YAML; it and `catalog.Catalog` are outside the [stable import set](./strat_custom.md#sdk_imports) and carry no compatibility promise):

```go
resolver, err := profile.NewResolver() // a resolver of its own holding every embedded profile
if err != nil {
	return err
}
if err = profile.Load(resolver, overlayYAML); err != nil { // overlay by name, or derive with extends
	return err
}
catalog.SetRuleProfiles(resolver, nil) // catalog is the runtime's *catalog.Catalog
```

Notes:

- Build the resolver with `profile.NewResolver()`; `catalog.EmbeddedRuleResolver()` is shared by the whole process and must never be loaded into.
- The second argument of `SetRuleProfiles` chooses the profile of an instrument; `nil` keeps "the `profile` of the instrument's market". Because the configuration accepts embedded profile names only, a profile derived with `extends` can only be used through a selection function you pass yourself; an overlay by name has no such restriction.
- This only affects the paths that resolve rules through the instrument catalog.

### Keys of a profile YAML

| Key | Content |
| --- | --- |
| `name`, `extends`, `desc`, `timezone` | Profile name, base profile, description, the time zone fee dates are read in |
| `default` | The default rule body |
| `rules[].match` | `symbol`, `product`, `asset`, `scope`, `kind` (one value or a list) and `inverse`; every field written must match, and at least one is required |
| `rules[].set` | The rule body merged when the rule matches |

Keys of a rule body:

| Key | Content |
| --- | --- |
| `multiplier` | Fallback contract multiplier, default 1 |
| `tradability` | `sell_lock_days`, `short_allowed`, `price_limit` (`none`/`lock`), `limit_up_pct`, `limit_down_pct`, `sessions` (session kind to `continuous`/`auction`/`closed`, with `default` as the fallback) |
| `sizing` | `lot`, `qty_step`, `fractional`, `odd_lot` (`none`/`close_all`/`sell`/`any`), `min_buy_qty`, `buy_qty_step`, `min_qty`, `max_qty`, `min_notional`, `tick`, `ticks` (a list of `{upto, tick}`, the last band with `upto: 0`) |
| `fees` | A list of components: `name`, `type` (`commission`/`tax`/`transfer`/`exchange`/`regulatory`/`clearing`/`other`), `basis` (`notional` on value/`unit` on quantity/`contract` per contract/`flat` per order), `rate`, `maker`, `close`, `close_today`, `rate_from`, `side` (`buy`/`sell`), `offsets`, `min`, `max`, `max_rate`, `round`, `round_mode`, `currency`, `schedule` (`{from, rate, ...}`), `disabled`. A rule set holds at most 8 components |
| `margin` | `mode` (`cash` fully paid/`rate` fixed margin rate/`leverage` chosen by the caller), `rate`, `maint`, `maint_is_init` (maintenance = initial when none is declared), `rate_short`, `maint_short`, `amount`, `amount_short`, `maint_amount`, `maint_amount_short`, `leverage`, `max_leverage`, `tiers`, `option` (`{rate, floor}`) |
| `settlement` | `cash_days`, `cash_reuse`, `daily_mark`, `funding`, `swap`, `dividend`, `accrued`, `delivery` (`cash`/`physical`), `exercise_policy` (`auto_close`/`exercise`), `coupon_record_days` |
| `position` | `mode` (`net`/`hedge`), `cover` (`none`/`close_today`/`yesterday_first`/`today_first`/`close`) |

## Historical rule versions

The instrument master keeps dated versions of each instrument. Once loaded, a backtest checks, sizes and charges every order with the version in force at the bar's time (minimum quantity, minimum notional, quantity step, price rounding, fees), and `s.Facts().Rules()` returns the rules of the current bar. Live trading uses the current rules. Versions are not used when `venues.<v>.market_snapshot` (a static historical market table) is configured.

Sources of versions:

- Live and crawler syncs write a new dated version whenever a venue fact changes (minimum notional, quantity step, leverage, fee rates, ...).
- Import: banexg and the exchange APIs only expose the current market table and no rule history, so earlier versions must be supplied. `banbot instrument import-rules --in rules.yml` imports a file (`--dry-run` only checks it). A version must be dated before the instrument's current stored version; facts left out inherit from the previous version.

```yaml
venue: binance
rules:
  - {symbol: "BTC/USDT:USDT", from: 2022-01-01, min_notional: 5, min_qty: 0.001, qty_step: 0.001, tick: 0.1}
  - {symbol: "BTC/USDT:USDT", from: 2023-06-01, min_notional: 100}
```

The CSV form has a header with `symbol`, `from` (date, RFC3339 or epoch s/ms), an optional `venue`, and any of `tick`, `lot`, `qty_step`, `min_qty`, `max_qty`, `min_notional`, `min_buy_qty`, `buy_qty_step`, `multiplier`, `margin_rate`, `max_leverage`, `maker`, `taker`.

Times before the earliest version follow `bt_rules_before_first`: `relaxed` (default) keeps step and price rounding but drops the minimum quantity and minimum notional (or lowers them to `bt_rules_floor_qty` / `bt_rules_floor_notional`), so today's stricter minimum order size is not applied to history; `earliest` uses the earliest version, closer to today's real constraints.

## Where the rule values come from

The profile values fall into three classes (checked 2026-12-12):

- **Mandated values** (set by an exchange or regulator, dated, checked against the official documents): the US SEC Section 31 fee and FINRA TAF (per share for stocks, per contract for options, including the pause in the fourth quarter of 2026), the NFA assessment fee, the Regulation NMS tick, US T+1; the Hong Kong spread tables (Part A for stocks with the 2025-08-04 and 2026-08-03 reduction phases, Part D for ETFs), stamp duty, trading fee, SFC and AFRC levies, settlement fee; China A-share stamp duty (halved on 2023-08-28), transfer fee (halved on 2022-04-29), exchange handling fee, buys in multiples of 100 shares and the 200-share STAR minimum, main board and STAR price limits, the 0.001 ETF tick; the exchange fees of CFFEX index futures and SHFE rebar; the ESMA retail leverage limits; the US listed equity short option margin formula (20% / 10%).
- **Defaults** (broker or venue negotiated, only a starting point): commissions (A-shares 0.025% with a CNY 5 minimum, Hong Kong 0.03% with a HKD 3 minimum, US stocks USD 0.005 per share, US options USD 0.65 per contract, US futures USD 0.85 per contract, bonds 0.002%) and crypto fee rates. The US stock, option and futures numbers were checked against Interactive Brokers' public price list and crypto spot against Binance; none of them is an exchange rule. Override them with `markets.<label>.rules` (see "Adjusting rules") or the venue's fee table.
- **Unverified** (no official text retrieved, placeholders): the Hong Kong commission, the fallback commission and margin rate of China futures, CME exchange fees and micro-contract fees, the US futures margin rate, US retail FX margin (NFA 2% / 5%), crypto contract fees and leverage / maintenance margin, bond commission and Treasury quote convention, lot and tick of exchange-traded bonds and convertibles, the ChiNext and Beijing exchange price limits and new-listing rules, the CSRC supervision levy and the commission cap, the SEC fee before 2023-02-27 and the TAF before 2024.

Board-specific A-share facts (10% / 20% / 30% limits, the STAR 200-share minimum then 1-share steps, the Beijing exchange 100 shares then 1-share steps, no limit during the first 5 trading days of a new listing, the risk-warning (ST) band, which went from 5% to 10% on the main board on 2026-07-06), ETF T+0 (bond, gold, cross-border and money-market ETFs), Hong Kong board lots and US fractional shares are venue facts supplied by the venue metadata; the profiles only keep main-board fallbacks. The full value / source / effective date table is in the developer document `doc/project/10_rule.md` ("Source table").

## Limits

- Fees are dated. Lot, step, minimum quantity and minimum notional can have stored historical versions; T+N and settlement cycle have no history. Periods without a stored version follow `bt_rules_before_first` (see "Historical rule versions").
- The limit prices of a day come first from the `limit_up`/`limit_down` columns of the data. For a side the row lacks, a rule set with a limit percentage and a row with a reference price (`pre_settle` for futures, `pre_close` for stocks) gives `reference x (1 +/- percentage)` rounded to the nearest tick. Without a percentage or a reference price that side is unknown and no price is invented (US futures are such a data gap today).
- The fallback close mode of China futures is one close flag, so the today/yesterday split and the close-today fee can only be estimated; in live trading the positions and fees reported by the venue are authoritative.
- Tiered margin uses the single rate of the tier the whole notional falls in; it is not progressive.
- Margin amounts and venue fees are not converted between currencies; they are read in the settlement currency.
- Values the profiles mark as broker defaults or unverified (commissions, futures margin rates, FX margin rates and so on) are a starting point; your broker decides the real cost. See "Where the rule values come from" for the classes.
