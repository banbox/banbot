"""Probe physical bars through a read-only local connection."""

import argparse
from datetime import datetime, timezone
import json
import os
import subprocess

from run_io import AGGREGATED, STEPS


def has_psql_config():
    return bool(os.environ.get("PGSERVICE") or os.environ.get("PGDATABASE"))


def query(sql):
    pg_env = dict(os.environ)
    pg_env.update(PGCONNECT_TIMEOUT="4", PGOPTIONS="-c default_transaction_read_only=on "
                  "-c statement_timeout=20000 -c max_parallel_workers_per_gather=0")
    if not has_psql_config():
        raise ValueError("set PGSERVICE or PGDATABASE to the same research database as config.yml")
    output = subprocess.check_output(
        ["psql", "-XqAtw", "-c", f"BEGIN READ ONLY; {sql.rstrip().rstrip(';')}; COMMIT;"],
        env=pg_env, text=True, timeout=25,
    ).strip()
    return json.loads(output)


def timestamp(day):
    return int(datetime.strptime(day, "%Y-%m-%d").replace(tzinfo=timezone.utc).timestamp() * 1000)


def coverage(sid, timeframe, start, end):
    step = STEPS[timeframe]
    physical = AGGREGATED.get(timeframe, timeframe)
    raw_step = STEPS[physical]
    table = f"kline_{physical}"
    return query(f"""
        SELECT json_build_object(
            'symbol', e.symbol, 'sid', e.id, 'timeframe', '{timeframe}', 'table', '{table}',
            'physical_first_ms', (SELECT time FROM {table} WHERE sid=e.id ORDER BY time LIMIT 1),
            'physical_last_ms', (SELECT time FROM {table} WHERE sid=e.id ORDER BY time DESC LIMIT 1),
            'start_ms', {start}, 'end_ms_exclusive', {end},
            'expected_bars', {(end - start) // step},
            'complete_bars', (SELECT count(*) FROM (
                SELECT (time / {step}) AS bucket FROM {table}
                WHERE sid=e.id AND time >= {start} AND time < {end}
                GROUP BY 1
                HAVING count(*) = {step // raw_step}
                   AND count(DISTINCT time) = {step // raw_step}
                   AND bool_and(time % {raw_step} = 0)
            ) AS bins)
        ) FROM exsymbol e
          WHERE e.id={int(sid)} AND NOT e.combined;
    """)


def funding_coverage(sid, start, end):
    return query(f"""
        SELECT json_build_object(
            'sid', {int(sid)}, 'start_ms_exclusive', {start}, 'end_ms_inclusive', {end},
            'first_settlement_ms', min(end_ms), 'last_settlement_ms', max(end_ms),
            'settlements', count(DISTINCT end_ms)
        )
        FROM funding_rate_8h
        WHERE sid = {int(sid)} AND end_ms > {start} AND end_ms <= {end}
          AND rate IS NOT NULL;
    """)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("start", help="UTC date YYYY-MM-DD, inclusive")
    parser.add_argument("end", help="UTC date YYYY-MM-DD, exclusive")
    parser.add_argument("--sid", nargs="+", type=int, required=True)
    parser.add_argument("--tf", nargs="+", choices=STEPS, default=list(STEPS))
    parser.add_argument("--funding", action="store_true",
                        help="include stored funding settlements in (start, end] by SID")
    args = parser.parse_args()
    start, end = timestamp(args.start), timestamp(args.end)
    if end <= start:
        parser.error("end must follow start")
    bars = [coverage(sid, tf, start, end) for sid in args.sid for tf in args.tf]
    result = bars
    if args.funding:
        result = {"klines": bars, "funding": [funding_coverage(sid, start, end) for sid in args.sid]}
    print(json.dumps(result, indent=2, ensure_ascii=False))
