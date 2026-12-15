#!/usr/bin/env bash
# Regenerate strat/migrate/testdata/equiv/golden/<case>/{orders.csv,detail.json} with the OLD engine (v0.9.7) on a
# database that holds exactly the bundled fixture bars.
#
#   WORK=DIR PG=postgres://user@127.0.0.1:5432 scripts/migrate_equiv/golden.sh
#
# Needs $WORK/banbot_old and $WORK/data/markets.json from a previous `run.sh build data` (or copy the bundled
# strat/migrate/testdata/equiv/data/markets.json to $WORK/data). The fixture database bbeq_fix is created from
# bbeq_old, emptied of klines and loaded with data/bars.csv.gz by loadfixture.sh.
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
EQ="$HERE/../../strat/migrate/testdata/equiv"
WORK="${WORK:?}"; PG="${PG:?}"
url() { echo "$PG/$1?sslmode=disable"; }
sql() { psql "$(url "$1")" -X -q -v ON_ERROR_STOP=1 -c "$2"; }
sql postgres "select pg_terminate_backend(pid) from pg_stat_activity where datname in ('bbeq_old','bbeq_fix') and pid<>pg_backend_pid()" >/dev/null
sql postgres "drop database if exists bbeq_fix"
sql postgres "create database bbeq_fix template bbeq_old"
"$HERE/loadfixture.sh" "$(url bbeq_fix)"
printf 'database:\n  url: %s\n  auto_create: true\n' "$(url bbeq_fix)" > "$WORK/db_fix.yml"
mkdir -p "$WORK/data" && cp "$EQ/data/markets.json" "$WORK/data/markets.json"
for f in "$EQ"/old/cases/*.yml; do
  c="$(basename "$f" .yml)"
  rm -rf "$WORK/g_$c"
  "$WORK/banbot_old" backtest --no-default --tz UTC --datadir "$WORK/data" --config "$f" --config "$WORK/db_fix.yml" --net-off --out "$WORK/g_$c" >/dev/null 2>"$WORK/g_$c.err"
  mkdir -p "$EQ/golden/$c"
  cp "$WORK/g_$c/orders.csv" "$EQ/golden/$c/orders.csv"
  python3 -I - "$WORK/g_$c/detail.json" "$EQ/golden/$c/detail.json" <<'PY'
import json, sys
d = json.load(open(sys.argv[1]))
keep = {k: d[k] for k in ("totProfit", "maxDrawDownPct", "orderNum")}
json.dump(keep, open(sys.argv[2], "w"), indent=1)
open(sys.argv[2], "a").write("\n")
PY
done
