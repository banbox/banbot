"""Compare a Banbot order ledger with cohort-shifted entries on cached market data."""

import argparse
from bisect import bisect_right
from collections import defaultdict
import csv
from dataclasses import dataclass
from datetime import datetime, timezone
import gzip
from heapq import nlargest
import json
import math
from pathlib import Path
import random
from statistics import median

from run_io import DAY_MS, digest, write_text

HOUR_MS = 3_600_000


def utc_ms(text):
    stamp = datetime.fromisoformat(text)
    if stamp.tzinfo is None:
        stamp = stamp.replace(tzinfo=timezone.utc)
    return int(stamp.timestamp() * 1000)


def csv_rows(path):
    opener = gzip.open if path.suffix == ".gz" else open
    with opener(path, "rt", encoding="utf-8", newline="") as stream:
        yield from csv.DictReader(stream)


@dataclass(frozen=True)
class Trade:
    symbol: str
    entered: int
    exited: int
    side: int
    notional: float
    entry_fee_rate: float
    exit_fee_rate: float
    pnl: float
    terminal: bool


def load_trades(path, start, end):
    trades = []
    for row in csv_rows(path):
        entered, exited = utc_ms(row["entAt"]), utc_ms(row["exitAt"])
        terminal = row["exitTag"] == "bot_stop" and exited >= end
        entry = float(row["entPrice"]) * float(row["entAmount"])
        exit_notional = float(row["exitPrice"]) * float(row["exitAmount"])
        rates = float(row["entFee"]) / entry, float(row["exitFee"]) / exit_notional
        pnl = float(row["profit"])
        if (not start <= entered < end or exited < entered or (exited > end and not terminal)
                or not math.isclose(float(row["entAmount"]), float(row["exitAmount"]), rel_tol=1e-8)
                or not all(map(math.isfinite, (entry, exit_notional, pnl, *rates)))
                or min(entry, exit_notional) <= 0):
            raise ValueError(f"invalid order or unmatched size for {row['symbol']} at {row['entAt']}")
        trades.append(Trade(row["symbol"], entered, exited, {"long": 1, "short": -1}[row["direction"]],
                            entry, *rates, pnl, terminal))
    return trades


def load_market(bars, funding, step):
    prices = {}
    rates = defaultdict(dict)
    for row in csv_rows(bars):
        stamp = int(row["time_ms"])
        key = row["symbol"], stamp
        values = float(row["open"]), float(row["close"])
        if stamp % step or key in prices or any(not math.isfinite(p) or p <= 0 for p in values):
            raise ValueError(f"invalid or duplicate bar {key}")
        prices[key] = values
    if funding is not None:
        for row in csv_rows(funding):
            stamp, rate = int(row["time_ms"]), float(row["rate"])
            points = rates[row["symbol"]]
            if stamp in points or not math.isfinite(rate):
                raise ValueError(f"invalid or duplicate funding observation at {stamp}")
            points[stamp] = rate
    indexes = {}
    for symbol, points in rates.items():
        stamps = sorted(points)
        cumulative = [0.0]
        for stamp in stamps:
            cumulative.append(cumulative[-1] + points[stamp])
        indexes[symbol] = stamps, cumulative
    return prices, indexes


def pnl_at(trade, delta, end, step, slip, prices, funding):
    entered, exited = trade.entered + delta, trade.exited + delta
    entry_bar = prices.get((trade.symbol, entered // step * step))
    if exited >= end:
        exit_bar, column = prices.get((trade.symbol, end - step)), 1
    else:
        exit_bar, column = prices.get((trade.symbol, exited // step * step)), 0
    if entry_bar is None or exit_bar is None:
        return None
    side = trade.side
    ratio = (exit_bar[column] * (1 - side * slip)) / (entry_bar[0] * (1 + side * slip))
    stamps, cumulative = funding.get(trade.symbol, ((), (0.0,)))
    cost = cumulative[bisect_right(stamps, min(exited, end))] - cumulative[bisect_right(stamps, entered)]
    return trade.notional * (side * (ratio - 1 - cost) - trade.entry_fee_rate - ratio * trade.exit_fee_rate)


def wins_removed(values):
    total = math.fsum(values)
    largest = nlargest(3, (value for value in values if value > 0))
    return total, total - sum(largest[:1]), total - sum(largest)


def random_entry_test(trades, prices, funding, *, start, end, step, cohort_ms, slip_bps, draws, seed):
    if (not trades or draws < 1 or not 0 <= slip_bps < 10_000 or step <= 0
            or DAY_MS % step or end % step or end <= start or cohort_ms <= 0):
        raise ValueError("need orders, positive draws and bar/cohort durations, aligned end, and valid window/slippage")
    cohorts = defaultdict(list)
    for trade in trades:
        cohorts[trade.entered // cohort_ms].append(trade)
    choices, observed_model = [], []
    for _, cohort in sorted(cohorts.items()):
        min_enter = min(trade.entered for trade in cohort)
        max_exit = max(trade.exited for trade in cohort)
        min_shift = -((min_enter - start) // DAY_MS)
        # A zero shift retains the engine's terminal fill timestamp, which can
        # be just beyond the window by the configured network delay.
        max_shift = max(0, (end - max_exit) // DAY_MS)
        pnl_options = []
        for days in range(min_shift, max_shift + 1):
            delta = days * DAY_MS
            values = tuple(pnl_at(trade, delta, end, step, slip_bps / 10000, prices, funding) for trade in cohort)
            if all(value is not None for value in values):
                pnl_options.append(values)
                if days == 0:
                    observed_model.extend(values)
            elif days == 0:
                raise ValueError(f"missing observed endpoint bar for cohort at {min_enter}")
        if not pnl_options:
            raise ValueError(f"no eligible shifts for cohort at {min_enter}")
        choices.append(pnl_options)
    actual = wins_removed([trade.pnl for trade in trades])
    modeled = wins_removed(observed_model)
    rng = random.Random(seed)
    null = [[], [], []]
    for _ in range(draws):
        values = [pnl for options in choices for pnl in rng.choice(options)]
        for sample, statistic in zip(null, wins_removed(values)):
            sample.append(statistic)
    statistics = {}
    for label, observed, realized, sample in zip(("net", "exclude_top1", "exclude_top3"), modeled, actual, null):
        sample.sort()
        exceed_model = sum(value >= observed for value in sample)
        exceed_actual = sum(value >= realized for value in sample)
        statistics[label] = {
            "observed_on_price_grid": observed, "observed_ledger": realized,
            "null_p05": sample[int((draws - 1) * .05)], "null_median": median(sample),
            "null_p95": sample[int((draws - 1) * .95)], "exceedances": exceed_model,
            "p_one_sided": (1 + exceed_model) / (draws + 1),
            "p_using_actual_fills_diagnostic": (1 + exceed_actual) / (draws + 1),
        }
    return {
        "schema_version": 1, "start_ms": start, "end_ms": end, "step_ms": step,
        "cohort_ms": cohort_ms, "seed": seed, "draws": draws, "slip_bps_per_side": slip_bps,
        "trades": len(trades), "cohorts": len(cohorts),
        "holding_ms_median": median(trade.exited - trade.entered for trade in trades),
        "eligible_shifts_min": min(map(len, choices)), "eligible_shifts_median": median(map(len, choices)),
        "fixed_cohorts": sum(len(options) == 1 for options in choices),
        "funding_symbols_in_input": sorted(funding), "statistics": statistics,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--orders", required=True, type=Path, help="Banbot orders.csv[.gz], UTC")
    parser.add_argument("--bars", required=True, type=Path, help="CSV[.gz]: symbol,time_ms,open,close")
    parser.add_argument("--funding", type=Path, help="CSV[.gz]: symbol,time_ms,rate with UTC settlement times")
    parser.add_argument("--start", required=True, help="inclusive UTC start")
    parser.add_argument("--end", required=True, help="exclusive UTC end")
    parser.add_argument("--step-ms", type=int, default=HOUR_MS)
    parser.add_argument("--cohort-ms", type=int, default=HOUR_MS)
    parser.add_argument("--slip-bps", required=True, type=float)
    parser.add_argument("--draws", type=int, default=9999)
    parser.add_argument("--seed", type=int, default=701)
    parser.add_argument("--output", type=Path, help="atomically publish JSON with SHA-256 hashes of the input files")
    args = parser.parse_args()
    try:
        start, end = utc_ms(args.start), utc_ms(args.end)
        if args.step_ms <= 0 or DAY_MS % args.step_ms or start % args.step_ms or end % args.step_ms:
            raise ValueError("bar duration must divide one UTC day and both window boundaries must align to it")
        if end <= start:
            raise ValueError("window end must follow start")
        inputs = {name: path for name, path in (("orders", args.orders), ("bars", args.bars),
                                                  ("funding", args.funding)) if path is not None}
        if args.output is not None and any(args.output.resolve() == path.resolve() for path in inputs.values()):
            raise ValueError("output must differ from the input files")
        hashes = {name: digest(path) for name, path in inputs.items()}
        trades = load_trades(args.orders, start, end)
        prices, funding = load_market(args.bars, args.funding, args.step_ms)
        if any(digest(path) != hashes[name] for name, path in inputs.items()):
            raise ValueError("input files changed while being read")
        result = random_entry_test(trades, prices, funding, start=start, end=end, step=args.step_ms,
                                   cohort_ms=args.cohort_ms, slip_bps=args.slip_bps,
                                   draws=args.draws, seed=args.seed)
        result["input_sha256"] = hashes
        body = json.dumps(result, indent=2, allow_nan=False) + "\n"
        if args.output is None:
            print(body, end="")
        else:
            write_text(args.output, body)
    except (ValueError, OSError, KeyError, ZeroDivisionError) as error:
        parser.exit(1, f"{error}\n")


if __name__ == "__main__":
    main()
