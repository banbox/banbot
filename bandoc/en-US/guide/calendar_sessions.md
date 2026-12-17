---
title: "Trading Calendars and Sessions"
---

Stocks, futures and similar markets trade only in certain sessions of a trading day, with lunch breaks, night sessions, holidays and half days. banbot binds every instrument to a trading calendar; bar bucketing, warm-up, instrument selection, strategy events and report annualisation all follow it. Crypto, which trades around the clock, uses the built-in 24x7 calendar and behaves exactly like fixed-length alignment. Calendars need no configuration: this page explains where they come from, how bars are bucketed by them, and what a strategy can use.

## What a calendar holds

A calendar is the list of trading days in one time zone, each with its sessions:

| Session kind | Meaning | Forms bars |
| --- | --- | --- |
| `pre` | Pre-market continuous trading | No |
| `open_auc` | Opening call auction | No |
| `regular` | Regular continuous trading | Yes |
| `close_auc` | Closing call auction | No |
| `post` | After-hours trading | No |
| `night` | Night session, listed under the trading day it settles in | Yes |

- A **trading day** is the integer `YYYYMMDD` in the calendar's time zone (e.g. `20240311`).
- **Bar-forming sessions** are `regular` and `night` only: only time inside them is trading time, and bar bucketing, `IsOpen` and the open and close instants look at nothing else. The other sessions only decide which trading day an instant belongs to and whether orders are accepted in them (the `tradability.sessions` of the rule profile, see [Trading Rules](./trading_rules.md)).
- A **night session** belongs to the trading day that follows: the session that starts on Friday at 21:00 is part of Monday's trading day.
- A **holiday** is simply a date inside the coverage that is not listed. A **half day** is a trading day flagged as closing early; its sessions end at the early close.

## Where calendars come from

Every instrument carries a `calendar_id` and a time zone `tz` in the instrument master, derived from the metadata of the data venue:

| Case | `calendar_id` |
| --- | --- |
| The venue trades around the clock (crypto) | `24x7` |
| The instrument's hours equal the default hours of its exchange | The exchange code (ISO 10383 MIC) |
| The instrument has hours of its own (e.g. a futures product with a different night session) | `<exchange>@<hash of the hours>`; instruments with the same hours share one calendar |
| The hours are unknown | The exchange code when there is one, else `<venue id>:<symbol>` |

Calendar data is obtained in this order, and only for the dates the local store lacks:

1. **The venue's trading calendar**: when the data venue provides one, the real trading days, holidays and half days come from it. An answer that lists dates without sessions is combined with the instrument's session templates.
2. **Session template fallback**: when the venue provides none, or does not cover the wanted dates, the recurring session templates of the instrument are expanded, skipping weekends only. A calendar obtained this way **does not know holidays or half days**.
3. **Local storage**: what was obtained is written to the database, the tables `calendar_day` and `calendar_cov` on TimescaleDB, `calendar_day_q` and `calendar_cov_q` on QuestDB, and is usable offline afterwards. The coverage record states whether the source is `provider` (the venue) or `template`. A template calendar is fetched again over its whole range, and upgraded, once the venue can serve it.

Loaded range:

- A **backtest** loads the configured time range and, when available, about 400 more days before it for warm-up. When the calendar does not cover the backtest range the run fails with `calendars [...] do not cover <start>-<end>: sync them with a venue that provides them` instead of silently falling back to 24x7 buckets; the part of a warm-up that reaches beyond the coverage is computed with fixed-length bars.
- A **live** process loads about 400 days behind and 30 days ahead of now, and extends the horizon periodically while it runs.

## How bars are bucketed

On the 24x7 calendar every timeframe is a fixed-length, epoch-aligned bucket (`1w` starts on Monday, `1M` is 30 days) and the trading day is the UTC date. Calendars with sessions follow the rules below.

### Intraday timeframes (below one day)

- Buckets are anchored at the open of the first bar-forming session of the trading day and accumulate **trading time**: one bucket per timeframe of trading time. Lunch breaks and the gap between the night and the day session do not count, so a bucket may span a gap.
- The last bucket of a trading day is cut at the close and never crosses into the next trading day.

Example: A-shares (09:30–11:30, 13:00–15:00)

| Timeframe | Buckets of one trading day |
| --- | --- |
| `1h` | 09:30–10:30, 10:30–11:30, 13:00–14:00, 14:00–15:00 |
| `30m` | One every 30 minutes from 09:30: 4 in the morning, 4 in the afternoon |

Example: the `1h` buckets of a Chinese future with a night session (night 21:00–23:00, day 09:00–10:15, 10:30–11:30, 13:30–15:00):

| Bucket | Note |
| --- | --- |
| 21:00–22:00, 22:00–23:00 | The night session of the evening before, part of the next trading day |
| 09:00–10:00 | |
| 10:00–11:15 | Spans the 10:15–10:30 break; still 60 minutes of trading time |
| 11:15–14:15 | Spans the lunch break |
| 14:15–15:00 | Cut at the close: 45 minutes only |

### Daily and longer

- The timestamp of a daily bucket is the local midnight of the trading day in the calendar's zone; it covers all trading from the open of the day's first bar-forming session to the close of its last one. With a night session, a trade on Friday at 21:30 belongs to the daily bar stamped Monday 00:00.
- `1w` is the calendar week (Monday-based) and `1M` the calendar month; the timestamp is the midnight of the first trading day of the week or month and the bucket ends at the close of its last trading day. A week or month without trading days has no bucket.
- Other whole-day timeframes (e.g. `3d`) are groups of N trading days counted from the first trading day of each year; the last group of a year may be shorter.

| Timeframe | 24x7 calendar | Calendar with sessions |
| --- | --- | --- |
| `1d` | The UTC day | One trading day (with its night session) |
| `1w` | Fixed 7 days from Monday | The trading days of the calendar week |
| `1M` | Fixed 30 days | The trading days of the calendar month |

The timestamp of a vendor's daily bar is mapped to the trading day's timestamp when it is stored; a daily bar on a non-trading day is dropped with a warning (except on a template calendar, where holidays are unknown). Bars are stored raw and adjusted at read time, see [Price Adjustment](./adjustment.md).

### Counting in trading time

Whatever looks back "N bars" counts on the calendar and never includes non-trading time:

- Strategy warm-up (`WarmupNum`) reaches back N bars that actually exist.
- The `back_period` of instrument selection is counted in the trading time of the market: `20d` is the last 20 trading days, a period below one day is that many hour or minute bars. On a market with a trading calendar, spellings like `1w` or `1M` are ambiguous (5 or 7 trading days?) and are rejected with a hint to write the days: `back_period "1w" is ambiguous on market cn_stock, which has a trading calendar: count trading days (e.g. 7d)`. On a market that trades around the clock a week and a month stay 7 and 30 days. See [Universe](./universe.md).
- The kline hole check only treats bars missing inside sessions as holes; lunch breaks, nights, weekends and holidays are not holes.

## What a strategy can use

Strategy code reads the calendar through the job and needs no market checks; an instrument that trades around the clock gets the 24x7 calendar, and every method is safe to call on it.

| Method | Description |
| --- | --- |
| `s.Facts().Cal() *calendar.Calendar` | The trading calendar of the instrument; `calendar.FullDay` around the clock |
| `s.Facts().TradingDay() (int32, bool)` | The trading day (`YYYYMMDD`) the current bar belongs to; `ok=false` between trading days |
| `s.Facts().IsOpen() bool` | Whether the market is inside a bar-forming session at the end of the current bar; always `true` around the clock |
| `kit.MinutesSinceOpen(s) (float64, bool)` | Wall-clock minutes from the open of the trading day to the end of the current bar; `ok=false` around the clock and outside trading days |
| `kit.MinutesToClose(s) (float64, bool)` | Minutes from the end of the current bar to the last close of the trading day (the early close on a half day), 0 on the closing bar; `ok=false` around the clock and outside trading days |

The calendar returned by `s.Facts().Cal()` can also be queried directly: `Is24x7()`, `Zone()`, `IsOpen(ts)`, `TradingDay(ts)`, `NextOpen(ts)`, `PrevClose(ts)`, `Day(date)` (with the session list and `HalfDay`), `Covers(ts)`, `HolidaysKnown()`. Time arguments and results are UTC milliseconds.

Set `TradeStrat.OnEvent` to receive trading-day and session events:

| Event | When | Around the clock |
| --- | --- | --- |
| `strat.EvtDayRoll` | The bar enters a new trading day; `evt.Day` is the new trading day | Delivered; the trading day is the UTC date |
| `strat.EvtSessionOpen` | The trading day opens (its first bar-forming session starts); `evt.TimeMS` is the open | Not delivered |
| `strat.EvtSessionClose` | The bar reaches the close of the day's last bar-forming session; `evt.TimeMS` is the close | Not delivered |

On one bar the order is the queued `EvtOrderRejected` events, `EvtDayRoll`, `EvtSessionOpen`, `EvtSuspend`/`EvtResume` (when the status changed), then the bar callback (`OnBar`), then `EvtSessionClose`. Warm-up bars deliver no events; order and content of the events are the same in backtests and live.

```go
func DayTrader(pol *config.RunPolicyConfig) *strat.TradeStrat {
	return &strat.TradeStrat{
		Spec: strat.Spec{
			WarmupNum: 30,
		},
		Handlers: strat.Handlers{
			OnBar: func(s *strat.StratJob) {
				// no entries in the first 30 minutes after the open
				if m, ok := kit.MinutesSinceOpen(s); ok && m < 30 {
					return
				}
				// close longs in the last 10 minutes before the close
				if m, ok := kit.MinutesToClose(s); ok && m <= 10 {
					if s.Orders().Count(strat.Long) > 0 {
						_ = s.Exit(strat.Tag("eod"), strat.OnSide(strat.Long))
					}
					return
				}
				// ... entry logic
			},
			OnEvent: func(s *strat.StratJob, evt *strat.Event) {
				switch evt.Kind {
				case strat.EvtDayRoll:
					// evt.Day is the new trading day (YYYYMMDD): reset per-day state
				case strat.EvtSessionClose:
					// the trading day closed
				}
			},
		},
	}
}
```

Intraday tools that work from UTC anchors (opening range, previous-day levels) are described in [Intraday session helpers](./strat_custom.md#intraday); the full event list and the cross-market conventions in [Strategies that run on every market](./strat_custom.md#multi_market).

### Positions and trading days

The sellable quantity under T+N and the today/yesterday split follow the trading-day roll of the instrument's calendar: in `s.Facts().Exposure()`, `Today` is what was opened since the last trading-day roll, `Yesterday` what was carried over it, and `Sellable` already excludes the quantity locked by T+N. See [Trading Rules](./trading_rules.md).

### Report annualisation

The annualisation factor of Sharpe, Sortino and similar metrics is the number of observation days per year of the portfolio: the union of the trading days of the markets involved, counted over the last 365 days.

- 365 when every instrument trades around the clock, or when the portfolio contains any such instrument;
- a single market uses its own trading days per year (about 252 for US stocks, about 243 for A-shares, depending on the holidays in the calendar);
- mixed markets (e.g. US stocks plus A-shares) use the union of trading days, between each member and 365;
- 365 when no calendar covers the last year.

See [Reports](./reports.md).

## Limits

- **Outside the coverage**: a calendar only answers for the dates it covers. Queries outside return `ok=false` (`IsOpen` is `false`); use `s.Facts().Cal().Covers(ts)` to tell "closed" from "unknown". Week, month and multi-day buckets need the whole week, month or year they depend on inside the coverage, otherwise they have no result.
- **Calendars without holidays**: a calendar expanded from session templates skips weekends only and reports `s.Facts().Cal().HolidaysKnown()` as `false`. Holidays are then treated as trading days: a whole day without bars is not a data hole, but `EvtSessionOpen`, `MinutesToClose` and the like do not reflect holidays or half days, and the annualisation factor comes out too high. Use a data venue that provides trading calendars when this matters.
- **Missing calendar**: when the calendar an instrument names is neither loaded nor stored, the instrument falls back to the 24x7 calendar with one warning; a backtest fails the coverage check instead of running on.
- **Fixed bar-forming sessions**: only `regular` and `night` form bars; trades of the pre-market, after-hours and auction sessions do not enter bar bucketing.
- **Timestamp semantics**: the timestamp of a daily bar on a calendar with sessions is the local midnight of the trading day, not UTC midnight; compare daily bars of different markets by trading day (`s.Facts().TradingDay()`), not by timestamp.
