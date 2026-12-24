---
title: "AI Advice (experimental)"
---

`ai_advice` lets a large language model say whether this is a time to open new positions, while code decides what is done with it. It is **experimental**: it is meant for replay in backtests and for paper accounts only, and cannot be used with a real account or an exchange testnet. It does not imply better returns, and there is no evidence that it gives any.

:::caution
Only replay in a backtest (`replay`) works at present. The paper modes `shadow` and `paper` are not connected to the trading process yet: a live or paper run configured with them stops with an error at start instead of ignoring them silently. This version also has no command that makes or exports a recording; a program that uses the package `llm/advice` has to export it.
:::

## What the Model Can Do

The model gives a **market posture**: whether long and short positions may be opened, and at what fraction (0 to 1) of their size, with a time until which it is valid. A posture has one of three effects on a new entry:

- **Pass**: exactly as without AI.
- **Shrink**: the size is multiplied by the fraction and the minimum order size is checked again; an entry below it is refused with the usual reason code.
- **Refuse**: the side is not allowed, the fraction is 0, or no posture is valid.

It cannot enlarge a position, change a price, a stop, the leverage or the instrument, or place an order. The size left to a shrunk entry is a limit when the order fills, also when the strategy writes another amount or cost to the order. The side is fixed too: a waiting order whose side the strategy changes is refused with `advice_direction` when it would fill. The fraction applies **to each entry, not to the total exposure**: a strategy that splits a position into several entries gets every one of them shrunk, and the posture does not limit their sum. The following has nothing to do with the AI and goes on when it is unavailable:

- stop-loss, take-profit and trailing stops of existing orders, and exits made by the strategy;
- liquidation and account halts;
- the position the engine re-opens at a continuous contract roll, and entries placed or approved by a person;
- a limit or stop entry that was accepted earlier: it stays and **can still fill after the posture turned to `no_new`**. Cancel it in the strategy if you do not want that.

With roll policy `manual`, what the strategy opens on the new contract is a new entry to the gate, `Orders().RollEntry` included. A posture that refuses entries can therefore end a position at the roll: the old contract is closed and the new one is not opened.

These do not pass the gate at all: external positions the bot takes over, accepted entries that are sent again after a restart, and the factor and statistical arbitrage engines.

A refused entry sends the `EvtOrderRejected` event and is counted in `rejectCounts` of the report:

| Reason code | Meaning |
| --- | --- |
| `advice_direction` | the posture does not allow this side, or the strategy changed the side of the waiting order |
| `advice_stale` | no posture is valid (expired, the question failed, no answer yet, or a hole in the recording) |
| `advice_scale_zero` | the side is allowed, at fraction 0 |
| `advice_miss` | replay: the recording does not cover this time |
| `advice_invalid` | the gate gave no usable answer |

Only time-series strategies (`time_series`) are covered. A backtest with `replay` refuses to start when the same run has a `factor` policy; test the time-series strategies on their own.

## Modes

| `mode` | Backtest | `env: dry_run` | `env: prod` / `test` |
| --- | --- | --- | --- |
| `off` (default) | no part | no part | no part |
| `replay` | applies the recording | refuses to start | refuses to start |
| `shadow` | same as `off`; the report says that no AI took part | not connected yet, refuses to start | refuses to start |
| `paper` | same as `off`; the report says that no AI took part | not connected yet, refuses to start | refuses to start |

The refusals at start hold for every trading run, also one that mixes `time_series` with `factor` policies.

Without the `ai_advice` section, or with `off`, orders and equity are exactly what they are without this feature.

## Replay in a Backtest

A backtest never calls a model. What a model would have answered at a past time cannot be reproduced, and it may already "know" what the market did next, so a backtest can only replay decisions that were **recorded at the time**:

1. Put the recording (JSONL) in the data directory. Its last line holds the number of records and their digest. A file that is cut, damaged or edited by hand, impossible times, and an answer that does not support its decision stop the backtest. This is no protection against forgery: whoever computes the digest again can write any content, so only use recordings whose origin you know.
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

Postures recorded in `shadow` mode take effect in a replay too, so you can record first and see later what they would have done. `replay` cannot be combined with `relay_sim_unfinish`.

## Replay Report {#replay_report}

The result directory has one more file, `advice.json`:

| Field | Meaning |
| --- | --- |
| `file`, `file_hash`, `records`, `models` | name and hash of the recording, number of records, models that answered |
| `recorded_ms`, `covered_ms` | start and end of the recorded time; the periods in it with a posture of any strategy or instrument |
| `entries` | `hit` (a posture was valid), `gap` (hole in the recording), `miss` (outside it); `passed`, `scaled`, `scaled_refused` (shrunk, then refused below the minimum order), `blocked` (gaps and misses included) and `by_reason` |
| `views`, `view_gaps`, `view_misses`, `first_miss_ms` | reads of the posture by a strategy: all, in a hole of the recording, outside it; first missing moment, 0 when there is none |
| `before_model_cutoff` | `true` when replayed time lies before the model's knowledge cutoff: it may have known the outcome, so the result is not reliable and the report warns with `ADVICE_BEFORE_MODEL_CUTOFF`. Present only when the `llm_models` entry has a `knowledge_cutoff` |
| `latency_ms` | distribution of the recorded time from question to answer |

The answer time is only reported; it is not added to any fill.

## Read the Posture in a Strategy

```go
if v, ok := s.Facts().Advice(); ok && !v.Active {
	return // no valid posture: new entries are being refused
}
```

`ok` is `false` when no AI is acting (off, or during warm-up): trade as usual. Reading the posture is optional, as the gate always applies.

All keys are listed in [Configuration](./configuration.md) and `doc/config.yml`. `review` (review of single orders) is not supported yet; any value is refused.
