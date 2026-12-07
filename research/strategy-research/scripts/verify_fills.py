"""Summarize completed trials and collect reusable Banbot TS fill evidence."""

import argparse
from bisect import bisect_right
from collections import defaultdict
from contextlib import ExitStack
import json
import math
from pathlib import Path
import re
import subprocess
import sys

from coverage import has_psql_config, query
from mcp_stdio import MCP
from run_io import (AGGREGATED, STEPS, TASK_DONE, closed_pnl_attribution, flat_field,
                    ms, num, read_json, read_orders, result_dir)


def series_rows(client, source, timeframe, sid, start, end, fields):
    args = {"source": source, "timeframe": timeframe, "sid": sid,
            "start_ms": start, "end_ms": end, "limit": 998, "fields": fields}
    while True:
        result = client.call("query_series", args)
        yield from result["data"]["data"]
        cursor = result["source"]["next_cursor"]
        if cursor is None:
            return
        if not args.get("after_ms", start - 1) < cursor < end:
            raise ValueError("MCP series cursor did not advance inside the query window")
        args["after_ms"] = cursor


def read_funding(sids, start, end, client=None):
    if client is not None:
        rows = ((sid, row["EndMS"], row["Values"].get("rate")) for sid in sorted(sids)
                for row in series_rows(client, "funding_rate", "8h", sid, start - STEPS["1d"], end, ["rate"]))
        return group_funding((sid, at, rate) for sid, at, rate in rows if start < at <= end and rate is not None)
    ids = ",".join(map(str, sorted(sids)))
    rows = query(f"""
        SELECT json_agg(json_build_array(sid, end_ms, rate) ORDER BY sid, end_ms)
        FROM funding_rate_8h
        WHERE sid IN ({ids}) AND ts >= {start - STEPS["1d"]} AND ts <= {end}
          AND end_ms > {start} AND end_ms <= {end} AND rate IS NOT NULL
    """) or []
    return group_funding(rows)


def group_funding(rows):
    by_sid = defaultdict(dict)
    for sid, at, rate in rows:
        rate = num(rate)
        if by_sid[sid].setdefault(at, rate) != rate:
            raise ValueError(f"conflicting funding rates for sid={sid} at {at}")
    return {sid: (sorted(points), [points[at] for at in sorted(points)]) for sid, points in by_sid.items()}


def funding_residual(order, rates, holding_end):
    sid = int(order["sid"])
    if sid not in rates:
        return None
    times, values = rates[sid]
    enter = ms(order["entAt"])
    if holding_end <= enter:
        return None
    lo, hi = bisect_right(times, enter), bisect_right(times, holding_end)
    sign = {"long": 1, "short": -1}[order["direction"]]
    expected = sign * num(order["entPrice"]) * num(order["entAmount"]) * math.fsum(values[lo:hi])
    return {"settlements_in_local_table": hi - lo, "expected": expected,
            "difference": num(order["funding"]) - expected}


def fetch_bars(timeframe, keys, client=None):
    if timeframe not in STEPS or timeframe in AGGREGATED:
        raise ValueError("fill-bar evidence requires a physical kline timeframe")
    if client is not None:
        return fetch_bars_mcp(client, timeframe, keys)
    by_sid = defaultdict(set)
    for sid, at in keys:
        by_sid[int(sid)].add(int(at))
    bars = {}
    for sid, times in by_sid.items():
        times = sorted(times)
        for offset in range(0, len(times), 500):
            batch = times[offset:offset + 500]
            values = ",".join(map(str, batch))
            rows = query(f"""
                SELECT json_agg(json_build_array(time, open, high, low, close, volume))
                FROM kline_{timeframe}
                WHERE sid={sid} AND time BETWEEN {batch[0]} AND {batch[-1]}
                  AND time IN ({values})
            """) or []
            for at, *ohlcv in rows:
                if (sid, at) in bars:
                    raise ValueError(f"duplicate {timeframe} bar for sid={sid} at {at}")
                bars[sid, at] = ohlcv
    return bars


def fetch_bars_mcp(client, timeframe, keys):
    step = STEPS[timeframe]
    fields = ["open", "high", "low", "close", "volume"]
    bins = defaultdict(set)
    for sid, at in keys:
        bins[sid, at // (step * 998)].add(at)
    bars = {}
    for (sid, _), times in sorted(bins.items()):
        for row in series_rows(client, "kline", timeframe, sid, min(times), max(times) + step, fields):
            at = row["TimeMS"]
            values = row["Values"]
            if at in times and row["Closed"] and row["EndMS"] == at + step and all(values.get(f) is not None for f in fields):
                if (sid, at) in bars:
                    raise ValueError(f"duplicate {timeframe} bar for sid={sid} at {at}")
                bars[sid, at] = [values[f] for f in fields]
    return bars


def fill_examples(orders, detail, timeframe, sample_count, client=None):
    # Always include the largest winner before the earliest examples.
    sample = sorted(enumerate(orders, 1), key=lambda pair: ms(pair[1]["entAt"]))
    if sample:
        largest = max(sample, key=lambda pair: num(pair[1]["profit"]))
        sample = [largest] + [pair for pair in sample if pair[0] != largest[0]]
    sample = sample[:sample_count]
    bar_ms = STEPS[timeframe] if timeframe else None
    keys = [(int(o["sid"]), ms(o[k]) // bar_ms * bar_ms)
            for _, o in sample for k in ("entAt", "exitAt")
            if bar_ms and ms(o[k]) < detail["endMS"]]
    bars = fetch_bars(timeframe, keys, client) if timeframe else {}
    examples = []
    for index, order in sample:
        row = {"row": index, "order": order}
        if bar_ms:
            for side in ("ent", "exit"):
                fill_at = ms(order[side + "At"])
                opened = fill_at // bar_ms * bar_ms
                row[side + "_bar"] = ({
                    "open_ms": opened, "close_ms": opened + bar_ms,
                    "ohlcv": bars.get((int(order["sid"]), opened)),
                } if fill_at < detail["endMS"] else None)
        examples.append(row)
    return examples


def summarize(trial, detail, orders, rates):
    by_symbol = defaultdict(lambda: {"trades": 0, "net_pnl": 0.0, "entry_notional": 0.0})
    events = defaultdict(lambda: [0, 0.0])
    funding = []
    for order in orders:
        enter, exit_ = (ms(order[k]) for k in ("entAt", "exitAt"))
        notional = num(order["entPrice"]) * num(order["entAmount"])
        symbol = by_symbol[order["symbol"]]
        symbol["trades"] += 1
        symbol["net_pnl"] += num(order["profit"])
        symbol["entry_notional"] += notional
        if enter < exit_:
            events[enter][0] += 1
            events[enter][1] += notional
            events[exit_][0] -= 1
            events[exit_][1] -= notional
        if rates is not None:
            funding.append(funding_residual(order, rates, min(exit_, detail["endMS"])))
    count = peak_count = 0
    notional = peak_notional = 0.0
    for _, (count_delta, notional_delta) in sorted(events.items()):
        count += count_delta
        notional += notional_delta
        peak_count, peak_notional = max(peak_count, count), max(peak_notional, notional)
    summary = {
        "id": trial["id"], "phase": trial["phase"], "task_id": trial["task_id"],
        "timeframes": list(dict.fromkeys(tf for policy in trial["config"].get("run_policy", [])
                                         for tf in policy.get("run_timeframes", []))),
        "start_ms": detail["startMS"], "end_ms": detail["endMS"], "orders": len(orders),
        "upi": detail["ulcerPerformanceIndex"], "return_pct": detail["totProfitPct"],
        "max_drawdown_pct": detail["showDrawDownPct"], "total_cost": detail["totFee"],
        "by_symbol": dict(sorted(by_symbol.items())),
        **closed_pnl_attribution([num(o["profit"]) for o in orders]),
        "peak_simultaneous_round_trips": peak_count, "peak_open_entry_notional": peak_notional,
    }
    if rates is not None:
        residuals = [abs(row["difference"]) for row in funding if row is not None]
        summary["funding_replay"] = {
            "compared_orders": len(residuals), "unverified_orders": len(orders) - len(residuals),
            "max_abs_error": max(residuals, default=None),
            "order_residuals": funding,
        }
    return summary


def markdown(rows):
    def metric(value):
        return "null" if value is None else f"{value:.3f}"

    print("| ID / task | Phase | TF | UPI | Return % | Drawdown % | Orders | Cost |")
    print("|---|---|---|---:|---:|---:|---:|---:|")
    for r in rows:
        metrics = [metric(r[k]) for k in ("upi", "return_pct", "max_drawdown_pct")]
        cells = [f'{r["id"]} / {r["task_id"]}', r["phase"], ", ".join(r["timeframes"]),
                 *metrics, str(r["orders"]), metric(r["total_cost"])]
        print("| " + " | ".join(cells) + " |")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run_dir", type=Path)
    parser.add_argument("--primary", help="include raw order examples for this trial")
    parser.add_argument("--sample", type=int, default=5, help="number of primary orders to include")
    parser.add_argument("--fill-tf", choices=[tf for tf in STEPS if tf not in AGGREGATED],
                        help="fetch primary samples' actual matching OHLCV")
    parser.add_argument("--funding", action="store_true",
                        help="replay local historical funding for completed trials (zero approximate APR)")
    parser.add_argument("--markdown", action="store_true", help="emit the trial table only")
    args = parser.parse_args()
    if args.sample < 1 or (args.fill_tf and not args.primary):
        parser.error("positive --sample and --primary with --fill-tf required")
    if args.markdown and (args.primary or args.fill_tf or args.funding):
        parser.error("--markdown emits only the table")
    trials = [read_json(path) for path in (args.run_dir / "trials").glob("*.json")]
    completed = sorted((t for t in trials if t["task"]["status"] == TASK_DONE), key=lambda t: t["task_id"])
    if not completed:
        raise ValueError("no completed trials")
    if args.primary and args.primary not in {t["id"] for t in completed}:
        raise ValueError(f"primary trial is missing or incomplete: {args.primary}")
    evidence = []
    for trial in completed:
        result = result_dir(args.run_dir, trial)
        if flat_field(result / "config.yml", "display_timezone") != "UTC":
            raise ValueError(f'{trial["id"]}: fill evidence requires display_timezone: UTC')
        detail = read_json(result / "detail.json")
        orders = read_orders(result)
        evidence.append((trial, result, detail, orders))
    with ExitStack() as stack:
        client = None
        if (args.funding or args.fill_tf) and not has_psql_config():
            log = stack.enter_context((args.run_dir / "mcp.stderr.log").open("a"))
            client = stack.enter_context(MCP(args.run_dir / "workspace", log))
        rates = None
        if args.funding:
            if any(num(flat_field(result / "config.yml", "bt_funding_apr") or 0)
                   for _, result, _, _ in evidence):
                raise ValueError("funding replay applies only to zero approximate APR")
            sids = {int(o["sid"]) for _, _, _, orders in evidence for o in orders}
            rates = read_funding(sids, min(d["startMS"] for _, _, d, _ in evidence),
                                 max(d["endMS"] for _, _, d, _ in evidence), client) if sids else {}
        rows = [summarize(trial, detail, orders, rates) for trial, _, detail, orders in evidence]
        if args.markdown:
            markdown(rows)
            return
        output = {"trials": rows, "unverified": ["signal visibility", "intrabar path", "order type"]}
        if rates is not None:
            output["funding_coverage"] = {sid: len(points[0]) for sid, points in rates.items()}
            output["unverified"].append("completeness of local funding history")
        if args.primary:
            _, _, detail, orders = next(item for item in evidence if item[0]["id"] == args.primary)
            output["primary"] = {"id": args.primary, "fill_timeframe": args.fill_tf,
                                 "examples": fill_examples(orders, detail, args.fill_tf, args.sample, client)}
        print(json.dumps(output, ensure_ascii=False, indent=2, allow_nan=False))


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, KeyError, RuntimeError, subprocess.SubprocessError) as error:
        sys.exit(str(error))
