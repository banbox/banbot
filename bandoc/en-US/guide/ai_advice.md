---
title: "AI Advice (experimental)"
---

`ai_advice` lets a large language model say whether this is a time to open new positions, while code decides what is done with it. It is **experimental**: it is meant for replay in backtests and for paper accounts only, and cannot be used with a real account or an exchange testnet. It does not imply better returns, and there is no evidence that it gives any.

:::caution
Start with `shadow`, which records and leaves trading alone. `paper` **refuses new entries when no posture can be had**: when the model is unavailable, the budget is used up or there is no recent market data, the entries that pass the gate are refused once the last posture has expired, until there is another one. Some entries do not pass it, see [What the Model Can Do](#gate).
:::

## What the Model Can Do {#gate}

The model gives a **market posture**: whether long and short positions may be opened, and at what fraction (0 to 1) of their size, with a time until which it is valid. A posture has one of three effects on a new entry:

- **Pass**: exactly as without AI.
- **Shrink**: the size is multiplied by the fraction and the minimum order size is checked again; an entry below it is refused with the usual reason code.
- **Refuse**: the side is not allowed, the fraction is 0, or no posture is valid.

The model only ever tightens **what the strategy asked for**; a later posture may well allow more than the one before it.

It cannot enlarge a position, change a price, a stop, the leverage or the instrument, or place an order. The size left to a shrunk entry is a limit when the order fills, also when the strategy writes another amount or cost to the order. The side is fixed too: a waiting order whose side the strategy changes is refused with `advice_direction` when it would fill. The fraction applies **to each entry, not to the total exposure**: a strategy that splits a position into several entries gets every one of them shrunk, and the posture does not limit their sum. The following has nothing to do with the AI and goes on when it is unavailable:

- stop-loss, take-profit and trailing stops of existing orders, and exits made by the strategy;
- liquidation and account halts;
- the position the engine re-opens at a continuous contract roll, and entries a person decided on: an administrator's own `force_enter`, or one an AI client asked for and an administrator approved with their password. An approval rule only limits what may be asked for and never carries out a `force_enter` by itself;
- a limit or stop entry that was accepted earlier: it stays and **can still fill after the posture turned to `no_new`**. Cancel it in the strategy if you do not want that.

With roll policy `manual`, what the strategy opens on the new contract is a new entry to the gate, `Orders().RollEntry` included. A posture that refuses entries can therefore end a position at the roll: the old contract is closed and the new one is not opened.

Entries of [signal scripts](./live_trading.md) pass the gate like those of a strategy, under the posture of the strategy that carries the script: neither activating a script nor a script pre-authorization rule makes its entries manual ones.

These do not pass the gate at all: external positions the bot takes over, accepted entries that are sent again after a restart, and the factor and statistical arbitrage engines.

A refused entry sends the `EvtOrderRejected` event and is counted in `rejectCounts` of the report:

| Reason code | Meaning |
| --- | --- |
| `advice_direction` | the posture does not allow this side, or the strategy changed the side of the waiting order |
| `advice_stale` | no posture is valid (expired, the question failed, no answer yet, or a hole in the recording) |
| `advice_scale_zero` | the side is allowed, at fraction 0 |
| `advice_miss` | replay: the recording does not cover this time |
| `advice_invalid` | the gate gave no usable answer |
| `advice_cooldown` | [`review.apply`](#review_apply) vetoed or closed an order of this side lately |

Only time-series strategies (`time_series`) are covered. A backtest with `replay` refuses to start when the same run has a `factor` policy; test the time-series strategies on their own.

## Modes

| `mode` | Backtest | `env: dry_run` | `env: prod` / `test` |
| --- | --- | --- | --- |
| `off` (default) | no part | no part | no part |
| `replay` | applies the recording | refuses to start | refuses to start |
| `shadow` | same as `off`; the report says that no AI took part | records what would have happened to each entry; orders are those of `off`, also when the advice cannot start (see `failed` in the status) | refuses to start |
| `paper` | same as `off`; the report says that no AI took part | limits new entries; refuses those that pass the gate while no posture is valid | refuses to start |

The refusals at start hold for every trading run, also one that mixes `time_series` with `factor` policies.

Without the `ai_advice` section, or with `off`, the gate is not bound, and orders and equity are those of a run without this feature.

## Use with a Paper Account {#paper}

This is a complete configuration for a dry run with public market data; it needs no exchange key. Every private value is a reference to an environment variable. In a configuration of your own, take over `name`, `llm_models` and `ai_advice`.

```yaml title="advice.yml"
name: my-bot                       # required by paper; different for every bot
env: dry_run
markets:
  crypto: {venue: binance, type: linear}
base_currency: USDT
pairs: ['BTC/USDT:USDT', 'ETH/USDT:USDT']
wallet_amounts: {USDT: 10000}
stake_amount: 500
leverage: 2
run_policy:
  - {name: 'examples:ma_cross', engine: time_series, run_timeframes: [1m]}   # built-in example
accounts:
  user1: {}
database:
  db_type: timescale
  url: ${BOT_DATABASE_URL}
  auto_create: true
api_server:
  enable: true
  bind_ip: 127.0.0.1
  port: 8001
  jwt_secret_key: ${BOT_JWT_SECRET}
  users:
    - {user: user1, pwd: '${BOT_PASSWORD}', acc_roles: {user1: admin}}
llm_models:
  advisor:
    name: your-model-id
    api_key: ${ADVISOR_API_KEY}
    base_url: ${ADVISOR_BASE_URL}   # such as https://your-provider/v1
ai_advice:
  mode: shadow                     # change to paper once you are satisfied
  model: advisor
  posture:
    every: 1h
    ttl: 2h                        # at least twice every
  budget:
    calls_per_day: 100
```

```sh
export BOT_DATABASE_URL='postgresql://user:password@127.0.0.1:5432/banbot?sslmode=disable'
export BOT_JWT_SECRET="$(openssl rand -base64 48)" BOT_PASSWORD='<12-or-more-characters>'
export ADVISOR_API_KEY='...' ADVISOR_BASE_URL='https://your-provider/v1'
./bot trade --datadir "$PWD/data" --no-default --config advice.yml
```

The bot collects the closed bars of its instruments into the database itself, there is nothing to download first. The model is shown only what was collected: up to 48 bars of an instrument, so **the first questions see fewer**. An instrument with fewer than 5 closed bars, or whose newest bar is late, is left out, and when none is left nothing is asked (`no_data`). Bars you downloaded earlier for the same instrument and timeframe count too, as long as they reach up to now.

Log in and look at the state; `X-Account` is the account name:

```sh
TOKEN=$(curl -sS http://127.0.0.1:8001/api/login -H 'Content-Type: application/json' \
  -d "{\"username\":\"user1\",\"password\":\"$BOT_PASSWORD\"}" | python3 -c 'import json,sys; print(json.load(sys.stdin)["token"])')
curl -sS http://127.0.0.1:8001/api/bot/advice/status -H "X-Authorization: Bearer $TOKEN" -H 'X-Account: user1'
curl -sS 'http://127.0.0.1:8001/api/bot/advice/decisions?limit=5' -H "X-Authorization: Bearer $TOKEN" -H 'X-Account: user1'
```

`/advice/score` and `/advice/export` work the same way, and there are matching MCP tools, see [Dashboard API](./dashboard_api.md#ai-advice). What `/advice/export` downloads can be replayed in a backtest.

### Read the Dashboard Page {#dashboard}

**AI decisions** in the live dashboard (`/dash/advice`) shows the same data for the selected account.

- **Status**: mode, posture source, the posture of each strategy and instrument with the time it has left, today's calls, tokens and cost (the limits are shared by every bot that uses the data directory), the reason the model is not asked, skipped ticks, failures and clock lead. In `shadow` mode a label says that nothing is enforced. When advice is not enabled, the page shows the configuration to start with.
- **Decisions**: newest first, with what each did (shadow ones are "not enforced"), latency and cost; filter by kind, instrument or status and open one for its frozen input, raw answer and validation result. The effect is the strongest recorded on any entry; a posture row also shows how many of the entries it decided passed, were made smaller or were refused.
- **AI-proposed entries** (only with `propose` on): questions, answers, failures and entry orders of this run, and the proposals without an entry by reason; see [Try it on Paper](#propose_paper).
- **Entries refused today**: in `paper` mode, the entries AI advice refused in the current UTC day by reason, each linked to the decision that caused it.
- **Scoring**: per model and prompt version, the profit difference made by the restrictions first, then hit rate and Brier score, only from 30 judged samples. Enforced decisions are shown apart from "if enforced" ones, which are hypothetical. It describes past paper decisions and is no evidence of future benefit.
- **Single-order reviews**: with `review.apply` the actions taken and the answers that changed nothing; whether they are on (or that review could not start and why; postures are unaffected), your own usage and the limit that applies, the breaker, counts, reasons for skipping (including queue drops), today's results and scores, all hypothetical. A coverage table lists asked, answered, timed out, failed and skipped per kind. Position-review scores are kept apart by trigger (`cadence` / `adverse`), never pooled. An entry restriction is a hit only when the order lost; a position review is a hit when leaving at the quoted price would have beaten the real exit; answers that arrived after the fill or exit are unscored.
- **Errors and cost**: the last error is shown with what to check for a wrong key, an unknown model or an unreachable endpoint; estimated dollars are always labelled; a posture says when it saw fewer bars than it wants.
- **Reason codes**: the foot of the page lists the `advice_*` codes that name a refused entry in the log and in order events, with their meaning.
- **Push a posture**: only for account administrators, on a `shadow` or `paper` bot with `posture.source: push`. A newer push replaces the previous one, also when it allows more.
- **Export JSONL**: the recording a backtest replays.

Everything a model wrote is shown as plain text.

The model is asked at start and then every `every`, once per strategy, waiting at most 2 minutes for an answer. **After a restart** it is not asked at start when the last posture of this bot is valid beyond the next regular question. An answer applies from the moment it arrives until `ttl` has passed; a failed question leaves the posture before it as it is.

After **any** failed question the model is asked again after 30 seconds, then 2 and 8 minutes later. If that fails too while the last posture is still valid, it is asked once more about 2 minutes before that posture runs out and at the moment it does, with the same waits after that. These early questions stop where they would use up calls the regular ones of the day still need.

Keep `ttl` at least twice `every`; with less, the start writes a warning. When a question fails or is answered late, only `ttl` − `every` is left to get another posture before `paper` refuses entries. When both are equal, already the time an answer takes leaves a gap.

**When a question fails**, the log and `last_error` in the status say why, as `<code>: <text>`: `unauthorized` (the key of the named `llm_models` entry was rejected), `forbidden`, `payment_required`, `model_not_found`, `not_found` (check `base_url`), `bad_request`, `rate_limited`, `unreachable`, `timeout`, `provider_error`, `bad_response`, `invalid_answer` (the model answered something else than a posture), `refused`, `no_data`. Neither shows keys or URLs.

**What the model sees**: instrument symbols and timeframes; returns, volatility, position in the range and the relative change of the other numeric columns over the last 48 closed bars; the share of rising instruments; side, exposure relative to equity and profit ratio of open positions, and the gross and net exposure; equity relative to its peak; the sides the strategy may open, `every` and `ttl`. **Amounts are not sent by default**; `share_account_data: true` adds equity, available funds, currency and each position's cost and profit. Keys, account names, strategy names, strategy source and news are not sent, and neither are the reasons the model gave earlier. The data goes to the model provider you configure.

**Cost**: 24 hours / `every` calls a day **for each strategy and each account** it trades on, plus the early retries after failures. `budget` limits calls, tokens and (with prices) dollars per UTC day; once it is used up, nothing is asked for the rest of the day, and **`paper` refuses entries from the expiry of the last posture until a question is answered again after midnight UTC**. The defaults are 200 calls and 300,000 tokens and are not enough for everything:

- `every: 5m` takes 288 calls a day for one strategy and account. `calls_per_day` must leave room for failures and restarts: a quarter more than the calls of a day, plus 3 for each strategy and account (33 instead of 24 with `every: 1h`). With less, `paper` refuses to start and `shadow` writes a warning. Each bot checks this for itself only: when several share a data directory, add up what they need.
- A question about 20 instruments reserves about 17,000 tokens, of which only the actual use is charged. When the provider does not report the use, the whole reservation is, so that 300,000 tokens last for about 17 questions. A failed question is **free** when the provider cannot have processed it: no connection was made, or it was turned down (HTTP 4xx without reported use). After a timeout, a broken connection or an HTTP 5xx it may have been, so the reservation stays charged. Its cost is then unknown for the single decision, and the dollars of the day contain it as an estimate. A warning in the log tells when a day of such questions would exceed `tokens_per_day`.

**Several bots in one data directory** share the store and this budget: one can use it up for all, see `shared_usage` in the status. Everything else is kept apart by the `name` of the bot and the account: no bot applies, shows, scores or exports the postures of another. So give them different names; two bots with the same `name` and account name cannot be told apart. Without a `name`, `paper` refuses to start, and `shadow` writes a warning because its records are mixed with those of other bots without one. Renaming a bot starts a new history, and records without a bot belong to none. After a restart, a bot takes up only its own postures of the same model.

**Retention**: decisions are never deleted. What a posture did to each entry is kept for `outcome_days` (default 180); older entries no longer count in the score. In `shadow` mode this is one row for every entry.

**Pushed postures**: with `posture.source: push` no model is called and none is needed. Your program sends postures to `POST /advice/posture`, valid for at most `ttl`. The newest one is what your program says now: it **replaces the one before it, also when it allows more**, and the audit notes when it does. The stricter one applies only between different sources and between `*` and a single instrument. As with every posture, it can never enlarge or add an entry of the strategy.

**A wrong clock**: when the clock ran ahead and is set back by more than a minute, postures from the wrong time are dropped, while the bot runs as well as after a restart. The next question or push brings a new one; until then `paper` refuses entries, for at most `every`. A question that was being answered at that moment expires. The records are kept, and `clock_lead_ms` in the status shows how far they are ahead until the clock has caught up.

## Review of Single Orders {#review}

`ai_advice.review` asks the model what it **would** do with single orders of a paper account. **By default it changes nothing**: no order, size, stop or exit is touched, in `shadow` and in `paper` alike. Every answer is stored as hypothetical and scored. [`review.apply`](#review_apply) is the opt-in that lets answers lower the risk of paper orders.

- `entries: true`: after a new entry has become an order, would it keep, shrink or refuse it, or tighten its stop?
- `exits_every`: at this interval after the entry of each open position, and once more when the position moves against it (half way to its stop, or three times its volatility per bar without a stop), would it hold, tighten the stop, reduce or close?

```yaml
name: my-bot                 # required by review
ai_advice:
  mode: shadow               # or paper; only review.apply acts differently in them
  model: advisor
  review:
    entries: true
    exits_every: 4h          # 15m to 24h; omit to ask about no position
    deadline: 20s            # 5s to 60s
    model: reviewer          # optional: an llm_models entry with its own key; omitted = model
    budget:
      calls_per_day: 150     # default
      tokens_per_day: 400000 # default
      usd_per_day: 4         # default (needs price_in and price_out); 0 = no limit
```

Not every order is asked about: none on bars shorter than 5 minutes or made in the callback of an auxiliary series, none that `paper` refuses, at most one entry per strategy, instrument and side per bar (at least 15 minutes apart), and at most 12 questions a day about one position. What is left out is counted by kind and reason in `review.skipped` of the status. A question that finds no time, budget or data is dropped, never queued for later. In `shadow` the orders are real, so those a shadow posture would refuse are reviewed too, and the model is told the size the order really has.

**Postures come first, but the provider's quota is shared.** By default reviews use the model entry of the postures: the same key, rate limit and quota. A posture that cannot be had makes `paper` stop opening positions. Reviews therefore stand down, and calls under way are cancelled, for 15 minutes after the provider refused either kind of call for its rate or quota, and with `posture.source: builtin` also while a failed posture question has not been made up for, while a strategy has no posture in force and while a round of postures is running. **What reviews have already used of a quota cannot be given back.** To separate them fully, set `review.model` to an `llm_models` entry with a key of its own; `paper` warns at start when both use one entry.

**Cost.** Reviews have a budget and a breaker of their own: using them up does not stop posture questions, and the other way round. The budget opens over the UTC day (15% at midnight), and positions may use at most 60% of it. Before each call the limits are checked against what it may use at most; a day is meant to stay within them: by default 150 calls, 400,000 tokens and 4 USD, which is what 400,000 tokens cost at 2.5 / 10 USD per million input / output tokens if every one were an output token. The USD figures are computed from `price_in` and `price_out` of the model entry, not from the provider's bill; without them the cost is unknown and only calls and tokens limit it (a positive `usd_per_day` written without them is refused at start). `usd_per_day: 0` means no limit. A provider that reports no usage is charged the whole reservation, about 10,000 tokens a call, so the tokens then last for about 40 calls.

**What the model sees**: features of closed bars, the parameters of the order or position as ratios, and the account as ratios (amounts only with `share_account_data: true`). The order tag, strategy and account names and earlier reasons are not sent.

**Reading the score.** `/advice/score` has groups for `entry_review` and `exit_review` with `if_enforced` and `review`, and `coverage` says how much was asked and answered and what was left out; what is left out need not be a random part. An entry review is judged only when it was answered before the fill: a veto or a smaller size is worked out from the realised result of that very order. An answer after the fill is about another choice (closing at once, not staying out) and is not scored. A position review is judged by whether **leaving then would have been better than the real exit**: the price when the answer arrived against the average price the position was closed at, without fees or slippage, whether or not the order made money. The figures are told apart by trigger (`review.triggers`): `cadence` reviews are asked on the interval, `adverse` ones only about positions in loss, and the two are never pooled. A tighter stop is only counted and is part of no rate, since what the price would have done to it is not simulated. Below 30 samples only counts are shown.

:::caution
These figures are hypothetical. They describe past paper orders, leave out what would have happened after a different decision, and are **no evidence that review improves results**.
:::

A backtest never asks. It applies the reviews of a recording only with `review.apply: true`; otherwise they are only counted as `reviews_ignored` in `advice.json`.

### Let Reviews Change Paper Orders {#review_apply}

With `review.apply: true` the answers of reviews act on the orders of a paper account. It is off by default, and a real account or an exchange testnet (`env: prod` / `test`) **refuses to start** with it, whatever `mode` says.

**What a review can do**, all of it towards less risk:

| Order | Answer | Effect |
| --- | --- | --- |
| reviewed entry | refuse | cancel it; if it has filled meanwhile, close it |
| reviewed entry | smaller size | cut that share of it, pending or filled; never more than the strategy asked for |
| reviewed entry | tighter stop | move its stop closer |
| open position | tighten, reduce, close | move the stop closer, close that share, or close it |

**What it cannot do**: open or enlarge anything, widen or remove a stop, change the leverage, instrument or side, or touch any order but the one reviewed. A new stop must be closer than the one in force, on the losing side of the price (and of the limit price of an entry that waits), and at least a minimum gap away, so that it is not an exit under another name.

**When it acts.** Answers never hold up a bar. An answer is taken at the next bar of the strategy that closes after it arrived, after the strategy's own callbacks. An answer more than 3 bars old by then (after a gap in the data, say) is recorded as expired and not applied. **Your strategy wins**: if it exits the order on that bar, or the order is already exiting, the answer is dropped. At most one answer changes an order per bar, and each answer is used once. A late answer is applied only if it still lowers risk then: a veto of an entry that has filled closes it; a stop that is no longer closer, or that the price has reached or nearly reached by the time it would be set, is skipped; an order that has closed is left alone. If the question fails, times out or is answered against the rules, the order stays exactly as the strategy has it.

**The stop of a review stays.** While a stop set by a review is in force, a request of your strategy that would loosen it (a looser price, no stop, or a smaller share) leaves the review's stop in place; the strategy can still move it closer. The first time this happens to an order it is recorded (`held`). The hold ends when the order closes, or when a stop that closes only a part has been used.

**The stop is confirmed.** `stop_moved` is recorded only after the order system holds the new stop. If it cannot be confirmed, the record says `refused`. In a paper run the confirmation can briefly delay the bar that applies it (at most a few seconds when the order system is busy).

**Bounds on a wrong model.** A cut that would leave less than the smallest order of the market, or less than 1% of the order, closes the whole order.

| Setting (`ai_advice.review`) | Default | Effect |
| --- | --- | --- |
| `veto_cooldown` | `15m` | after a review vetoes or closes an order, new entries of the same strategy, instrument and side are refused (`advice_cooldown`); `0s` turns it off |
| `max_actions_per_position` | `3` | most actions reviews take on one order |
| `max_actions_per_day` | `20` | most actions reviews take per strategy in a UTC day, counted since the robot started |

The worst a wrong or hostile model can do is this: close every position it is asked about early, paying fees and missing what the trade would have made, up to the caps above. It cannot make any position larger, open one, or loosen a stop, so exposure never grows.

**One strategy can opt out** while the others are applied: set `no_review_apply: true` on its `run_policy` entry. Its reviews are still recorded.

**Try it on paper.**

1. Run with `mode: shadow` and `review.apply: true` first. Every action is worked out and recorded, no order changes, and the review scores keep judging what it would have done.
2. Switch to `mode: paper`. Applied actions change paper orders; exits they cause have the tag `ai_review`.
3. Read **AI decisions** in the dashboard: actions taken (entry cancelled, entry made smaller, stop tightened, position reduced, closed) and the answers that changed nothing, by reason. `/advice/status` has the same as `review.applied` and `review.dropped`, since the robot started.

**Reading the results.** A review that changed an order is counted in `review.applied` of `/advice/score` and is **not scored**: a paper run cannot know what the order would have done otherwise. A vetoed entry never traded, a closed position never ran on, and later entries depend on both. Other reviews of an order that was changed are left out (`review.altered`). To compare, replay the same recording twice in a backtest, with `review.apply` true and false, and compare the two reports. That shows what the recorded answers changed on the recorded bars, not how good the model is.

**Replay.** A backtest with `mode: replay` and `review.apply: true` applies the recorded answers at the same bars with the same rules. Entry reviews are found by strategy, instrument, bar, tag and side; position reviews by the open position with that side, tag and entry bar (of several, the one in the same order; each answer gets its own order). An entry the paper run did not ask about for its rate or budget limit is recorded as such and counts as `not_asked`, not as a miss. A run that differs from the paper one (other data, fills or strategy) shows it in `reviews` of `advice.json` and in the warning `ADVICE_REVIEW_DIVERGED`.

## AI-Proposed Entries {#propose}

`ai_advice.propose` lets a **strategy written for it** ask a model for an entry. It is **off by default** and meant for paper trading and backtest replay only; `env: prod` / `test` always refuse to start. It is experimental and does not claim to improve returns.

The model decides three things: the direction (long, short or none), the fraction of the maximum size the strategy set, and the stop price. Instrument, leverage, the maximum size and the order type come from code; the stop must be on the losing side within the distances the strategy gave. No answer, a late one, or one that breaks a rule opens **nothing**.

```go
return &strat.TradeStrat{
	Spec: strat.Spec{WarmupNum: 100},
	Handlers: strat.Handlers{
		OnBar: func(s *strat.StratJob) {
			if s.Orders().Count(strat.Both) == 0 {
				s.Propose(strat.ProposeSpec{Tag: "ai", SizeRate: 0.5, MinStopDist: 0.005, MaxStopDist: 0.05,
					Facts: map[string]float64{"trend": 1}})
			}
		},
		OnProposal: func(s *strat.StratJob, p *strat.Proposal) {
			if p.Action() != "none" {
				_ = s.EnterProposal(p)
			}
		},
	},
}
```

- `Propose` works only in the main bar callback and needs 48 closed bars; with an order or an unanswered question it returns `false` and the reason.
- The answer arrives through `OnProposal` before the callback of the **next bar**.
- `EnterProposal` places a limit order at the current close that lasts one bar. Its size is the strategy's normal stake × `SizeRate` × the model's ratio, never more than a normal entry. It refuses with `stale_price` when the price has moved so that the stop no longer fits.
- Exits stay the strategy's own; `ProposalTakeProfit` adds a take-profit price.
- With a posture source configured the posture also gates proposed entries; for proposals alone set `posture.source: off`.
- AI-proposed entries are **not** sent to the order review (`review`).

### Try it on Paper {#propose_paper}

The built-in example `examples:ai_entry` is written as above: it asks while it holds nothing (stop 0.5% to 3% away, at most half of a normal entry), places a limit order that lasts one bar, and closes after `hold` bars (default 12). Change two places of the [paper configuration](#paper): make the `run_policy` entry `{name: 'examples:ai_entry', engine: time_series, run_timeframes: [15m]}`, and replace `ai_advice` with the following (`propose.budget` holds the daily limits):

```yaml
ai_advice:
  mode: shadow                     # records proposals only; switch to paper to enter on them
  posture:
    source: off                    # proposals only; with builtin the posture gates proposed entries too
  propose:
    enabled: true
    model: advisor                 # ai_advice.model when omitted
    deadline: 20s                  # 5s to 60s, never past the next close
    calls_per_run: 200             # most questions this run asks the model, 0 = no limit
    # usd_per_run: 1               # cost cap of this run, needs price_in / price_out
    budget:                        # daily limits of proposals alone (the defaults)
      calls_per_day: 100
      tokens_per_day: 200000
```

All the model can influence is **the direction, the ratio (at most the size the strategy set) and the stop price**; instrument, leverage, order type, validity and exits are out of its reach. A question holds price ratios, relative volume, the strategy's `Facts` and account ratios; amounts are sent only with `share_account_data: true`. Only strategies `ai_advice` covers, on the default account only, may ask (other accounts get `not_covered`).

Asking never holds up a bar: the answer is used with the next bar at the latest. No answer in time, a failed call, an answer against the rules, a used-up budget or a full queue just mean **no entry**. Proposals have their own daily budget, `propose.budget`, and take nothing from the reviews. A question whose turn comes with too little time left for a call is not sent to the model (`no_time`), so when more jobs ask on one bar than the model can answer in time, the later ones get no answer. After questions failed on 5 bars in a row, a bar with any answer not counting, asking pauses (10 minutes, doubling up to 2 hours). `usd_per_run` holds each question at its largest possible cost, so a run may stop asking a little below the cap.

The **AI-proposed entries** block of the **AI decisions** page and `propose` of `/advice/status` count questions, answers, failures, entry orders and the proposals without an entry by reason. Common reason codes:

| Code | Meaning |
| --- | --- |
| `model_none` | the model saw no entry |
| `timeout` | no answer before the next bar |
| `error`, `invalid`, `refused` | the call failed, the answer broke a rule, the model refused |
| `over_budget` | the daily or per-run limit is used up |
| `queue_full`, `breaker` | too many questions waiting, paused after failures |
| `no_time` | too little time was left when its turn came; not sent to the model |
| `posture_priority` | posture questions or a provider rate limit come first |
| `bar_expired`, `stale_bar` | the bar or the answer came too late |
| `stale_price`, `price_rescaled` | the price left what the answer allows, prices were adjusted |
| `shadow` | mode `shadow`, recorded only |

The decisions page filtered by kind `entry_proposal` shows the frozen input, the model's text and the outcome of every question. In the scores proposals form a group of their own that only says whether closed orders won: there is no run without the model to compare with, so it is no evidence that the model helps.

### Replay {#propose_replay}

Download `/advice/export` and [replay it in a backtest](#replay) with `mode: replay` and `propose.enabled: true` (same strategy, timeframe, data and `Facts` as recorded). The replay looks the recording up by the same input; a proposal the paper run dropped for being late is recorded as expired, so the replay enters nothing for it either.

A recording of a paper run replays the decisions only for the bars the backtest also asks on. A strategy asks according to what it holds, and paper and backtest fill differently: one early difference, say an order that filled a bar sooner, changes which later bars ask, so the entries of the two runs can differ from there on. For paper recordings set `on_miss: block`; with the default `error` the backtest fails as soon as it asks on a bar the paper run did not.

`proposals` in `advice.json` counts hits, other account states, misses, answers without entry, entry orders placed (`entered` includes orders that never filled, which the order history does not keep) and `unused`: recorded proposals within the replayed time that the backtest never asked for. Any of those raises the warning `ADVICE_PROPOSAL_UNUSED`: the result is not the recorded run.

## Replay in a Backtest {#replay}

A backtest never calls a model. What a model would have answered at a past time cannot be reproduced, and it may already "know" what the market did next, so a backtest can only replay decisions that were **recorded at the time**:

1. Put the recording (JSONL, downloaded from `/advice/export` of a paper account) in the data directory. Its last line holds the number of records and their digest. A file that is cut or damaged, an edit that leaves the digest as it was, impossible times, and an answer that does not support its decision stop the backtest. This is no protection against forgery: whoever computes the digest again can write any content, so only use recordings whose origin you know.
2. The policy names in the recording must match the `run_policy` names (`name`, `name_2` ... when a name repeats); instruments are written `market label@symbol`, or `*` for all.
3. Configure and run the backtest with a time range inside the recording:

```yaml
ai_advice:
  mode: replay
  # policies: [my:trend]   # only these strategies; all when omitted
  replay:
    file: $advice/recording.jsonl   # $ or @ is the data directory
    on_miss: error                  # or block
```

4. Run the same range with `mode: off` and compare the two reports; only that shows what the decisions changed.

The recording of a strategy and instrument reaches from its first posture taking effect to the expiry of its last. A failed question extends it only when it was asked within one posture lifetime of the rest:

- **A gap inside it** refuses new entries. A question may have failed or a posture expired, but the recorder may also have been off or records may be missing; the file cannot tell which. The report counts these entries as `gap` and the reads of a strategy that looks at the posture itself as `view_gaps`; the warning `ADVICE_REPLAY_GAPS` shows the share of both.
- **Outside it** nothing is known. `on_miss: error` fails the backtest and names the recorded time and the first missing moment; `block` skips those entries, and the report states their number in the warning `ADVICE_REPLAY_PARTIAL`.

Postures recorded in `shadow` mode take effect in a replay too, so you can record first and see later what they would have done. `replay` cannot be combined with `relay_sim_unfinish`. With `backtest --separate` every policy is run on its own: it replays the recording if `policies` covers it and runs without advice otherwise.

The backtest preflight and the run itself fail when the file of `replay.file` does not exist, and name the path they looked at (`$/` or `@/` is the data directory).

## Replay Report {#replay_report}

The result directory has one more file, `advice.json`:

| Field | Meaning |
| --- | --- |
| `mode`, `on_miss` | `replay` and the `on_miss` in force |
| `file`, `file_hash`, `records`, `models` | name and hash of the recording, number of records, models that answered |
| `recorded_ms`, `covered_ms` | start and end of the recorded time; the periods in it with a posture of any strategy or instrument |
| `entries` | `hit` (a posture was valid), `gap` (hole in the recording), `miss` (outside it); `passed`, `scaled`, `scaled_refused` (shrunk, then refused below the minimum order), `blocked` (gaps and misses included) and `by_reason` |
| `proposals` | Only with [proposals](#propose): `hit`, `drifted`, `miss`, `none`, `entered` |
| `reviews` | Only with [`review.apply`](#review_apply): `hit`, `drifted` (another entry price, or another effect than the paper run recorded), `miss` (entries without a recorded review, left as they are), `applied`, `unused`, `not_asked` (skipped by the paper run for its rate or budget), `held` (orders whose looser stop was held back) |
| `reviews_ignored` | [reviews](#review) in a recording whose reviews the run does not apply |
| `views`, `view_gaps`, `view_misses`, `first_miss_ms` | reads of the posture by a strategy: all, in a hole of the recording, outside it; first missing moment, 0 when there is none |
| `before_model_cutoff` | `true` when replayed time lies before the model's knowledge cutoff: it may have known the outcome, so the result is not reliable and the report warns with `ADVICE_BEFORE_MODEL_CUTOFF`. Present only when the `llm_models` entry has a `knowledge_cutoff` |
| `latency_ms` | distribution of the recorded time from question to answer |

The answer time is only reported; it is not added to any fill.

The backtest report page shows this file as **AI participation**, together with the `ADVICE_*` warnings. To see what the decisions changed, run the range with `mode: off` too and compare the two runs in the backtest history.

## Read the Posture in a Strategy

```go
if v, ok := s.Facts().Advice(); ok && !v.Active {
	return // no valid posture: new entries are being refused
}
```

`ok` is `false` when no AI is acting on this strategy (off, `shadow`, a strategy that `policies` leaves out, or warm-up): trade as usual. Reading the posture is optional: the gate applies whether or not the strategy reads it.

All keys are listed in [Configuration](./configuration.md) and `doc/config.yml`. [Review of single orders](#review) is set under `review`.
