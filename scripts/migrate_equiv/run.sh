#!/usr/bin/env bash
# Full comparison of the old engine (v0.9.7) with the converted configuration and strategies on the new engine, on a
# database of real klines. The CI test (strat/migrate/equiv) does the same on the small bundled fixture.
#
#   WORK=DIR PG=postgres://user@127.0.0.1:5432 SRC_DB=URL EXINFO=exchangeInfo.json scripts/migrate_equiv/run.sh [stage...]
#
# WORK     empty scratch directory (binaries, configs, outputs, report.txt)
# PG       server URL without database; the script creates and drops bbeq_old / bbeq_new
# SRC_DB   full URL of a database holding binance linear 15m/1h/1d klines of BTC, ETH, SOL (old or current schema)
# EXINFO   a saved binance fapi exchangeInfo.json, turned into the market snapshot of both engines
# START/END  backtest window of every case (default 2024-02-05 / 2024-03-15; data is copied for 2023-12-15..2024-04-01)
# CASES    subset of the case names in old/cases (also run by the CI test) and old/cases_real (real data only: 1m klines, a pairlist)
#
# stages (default all):
#   build    old engine from `git archive v0.9.7`; new engine from this checkout; both carry the equivalence strategies,
#            the new ones are the output of `tool migrate-strategy`
#   data     bbeq_old (old schema + klines), then bbeq_new as a template copy upgraded by `tool db-migrate --apply`
#   run      per case: the old configuration on the old engine, the converted configuration on the new engine
#   compare  `tool compare-orders` per case, known differences from strat/migrate/testdata/equiv/explained.json
#   nocompat the converted configuration WITHOUT the bt_compat preset on the new engine against the same old results,
#            for NOCOMPAT_CASES (default: demo trail_stop sl_tp); no explained differences, the numbers go to
#            report_nocompat.txt and show what dropping the preset changes (needs the run stage's old results)
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
REPO="$(cd "$HERE/../.." && pwd)"
EQ="$REPO/strat/migrate/testdata/equiv"
WORK="${WORK:?set WORK to a scratch directory}"
PG="${PG:?set PG}"; SRC_DB="${SRC_DB:?set SRC_DB}"; EXINFO="${EXINFO:?set EXINFO}"
START="${START:-2024-02-05}"; END="${END:-2024-03-15}"
CASES="${CASES:-$(cd "$EQ/old" && ls cases/*.yml cases_real/*.yml | xargs -n1 basename | sed 's/\.yml$//' | tr '\n' ' ')}"
NOCOMPAT_CASES="${NOCOMPAT_CASES:-demo trail_stop sl_tp}"
STAGES="${*:-build data run compare nocompat}"
SYMS="BTC/USDT:USDT,ETH/USDT:USDT,SOL/USDT:USDT"
mkdir -p "$WORK"
has() { [[ " $STAGES " == *" $1 "* ]]; }
url() { echo "$PG/$1?sslmode=disable"; }
sql() { psql "$(url "$1")" -X -q -v ON_ERROR_STOP=1 -c "$2"; }
common=(--no-default --tz UTC --datadir "$WORK/data")

if has build; then
  rm -rf "$WORK/old_src" "$WORK/new_src" "$WORK/conv" && mkdir -p "$WORK/old_src" "$WORK/new_src/zz_main" "$WORK/conv/eqv"
  (cd "$REPO" && git archive v0.9.7) | tar -x -C "$WORK/old_src"
  mkdir -p "$WORK/old_src/zz_strats/eqv" "$WORK/old_src/zz_main"
  for f in "$EQ"/old/strat/*.go.txt; do cp "$f" "$WORK/old_src/zz_strats/eqv/$(basename "${f%.txt}")"; cp "$f" "$WORK/conv/eqv/$(basename "${f%.txt}")"; done
  cp "$EQ/old/main.go.txt" "$WORK/old_src/zz_main/main.go"
  (cd "$WORK/old_src" && go build -o "$WORK/banbot_old" ./zz_main)
  (cd "$REPO" && go build -o "$WORK/banbot_tool" .)
  "$WORK/banbot_tool" tool migrate-strategy --out "$WORK/conv/out" "$WORK/conv/eqv" | tee "$WORK/convert.log" | tail -3
  (cd "$REPO" && git ls-files -co --exclude-standard -z | rsync -a --from0 --files-from=- ./ "$WORK/new_src/")
  mkdir -p "$WORK/new_src/zz_strats" && cp -R "$WORK/conv/out" "$WORK/new_src/zz_strats/eqv"
  cp "$EQ/new_main.go.txt" "$WORK/new_src/zz_main/main.go"
  (cd "$WORK/new_src" && go build -o "$WORK/banbot_new" ./zz_main)
fi

# old configurations of every case, the snapshot hash filled in
prepare() {
  mkdir -p "$WORK/data" "$WORK/old_cfg"
  SHA="$(python3 "$HERE/markets.py" "$EXINFO" "$WORK/data" "$SYMS" | tail -1)"
  for c in $CASES; do
    sed -e "s/market_snapshot_sha256:.*/market_snapshot_sha256: $SHA/" -e "s/^time_start:.*/time_start: '$START'/" -e "s/^time_end:.*/time_end: '$END'/" "$(ls "$EQ"/old/cases*/"$c.yml")" > "$WORK/old_cfg/$c.yml"
  done
  printf 'database:\n  url: %s\n  auto_create: true\n' "$(url bbeq_old)" > "$WORK/db_old.yml"
  printf 'database:\n  url: %s\n  auto_create: true\n' "$(url bbeq_new)" > "$WORK/db_new.yml"
  rm -rf "$WORK/new_cfg" && "$WORK/banbot_tool" tool migrate-strategy --out "$WORK/new_cfg" "$WORK/old_cfg" > "$WORK/convert_cfg.log" || true
}

if has data; then
  prepare
  for db in bbeq_old bbeq_new; do
    sql postgres "select pg_terminate_backend(pid) from pg_stat_activity where datname='$db' and pid<>pg_backend_pid()" >/dev/null
    sql postgres "drop database if exists $db"
  done
  sql postgres "create database bbeq_old"
  first="${CASES%% *}"
  # one old-engine run builds the schema and the exsymbol rows of the snapshot (it stops for lack of klines)
  "$WORK/banbot_old" backtest "${common[@]}" --config "$WORK/old_cfg/$first.yml" --config "$WORK/db_old.yml" --net-off --out "$WORK/o_schema" >/dev/null 2>&1 || true
  FROM=$(python3 -I -c "import datetime as d;print(int(d.datetime(2023,12,15,tzinfo=d.timezone.utc).timestamp()*1000))")
  TO=$(python3 -I -c "import datetime as d;print(int(d.datetime(2024,4,1,tzinfo=d.timezone.utc).timestamp()*1000))")
  "$HERE/loaddata.sh" "$SRC_DB" "$(url bbeq_old)" "$FROM" "$TO" "$SYMS" "1m 15m 1h 1d"
fi

if has run; then
  prepare
  for c in $CASES; do
    "$WORK/banbot_old" backtest "${common[@]}" --config "$WORK/old_cfg/$c.yml" --config "$WORK/db_old.yml" --net-off --out "$WORK/o_$c" >/dev/null 2>"$WORK/o_$c.err" || echo "old $c failed, see $WORK/o_$c.err"
  done
  # the old engine is done with its database: copy it, then upgrade the copy
  sql postgres "select pg_terminate_backend(pid) from pg_stat_activity where datname='bbeq_old' and pid<>pg_backend_pid()" >/dev/null
  sql postgres "drop database if exists bbeq_new"
  sql postgres "create database bbeq_new template bbeq_old"
  "$WORK/banbot_new" tool db-migrate --apply --no-default --datadir "$WORK/data" --config "$WORK/new_cfg/$(echo $CASES | cut -d' ' -f1).yml" --config "$WORK/db_new.yml" >"$WORK/db_migrate.log" 2>&1 || { echo "db-migrate failed, see $WORK/db_migrate.log"; exit 1; }
  for c in $CASES; do
    "$WORK/banbot_new" backtest "${common[@]}" --config "$WORK/new_cfg/$c.yml" --config "$WORK/db_new.yml" --net-off --out "$WORK/n_$c" >/dev/null 2>"$WORK/n_$c.err" || echo "new $c failed, see $WORK/n_$c.err"
  done
fi

if has compare; then
  : > "$WORK/report.txt"
  bad=0
  for c in $CASES; do
    if "$WORK/banbot_tool" tool compare-orders --explained "$EQ/explained.json" --case "$c@real" "$WORK/o_$c" "$WORK/n_$c" >> "$WORK/report.txt" 2>&1; then :; else bad=$((bad+1)); fi
  done
  cat "$WORK/report.txt"
  [ "$bad" = 0 ] || { echo "$bad case(s) differ"; exit 1; }
fi

if has nocompat; then
  : > "$WORK/report_nocompat.txt"
  mkdir -p "$WORK/nc_cfg"
  for c in $NOCOMPAT_CASES; do
    grep -v '^bt_compat:' "$WORK/new_cfg/$c.yml" > "$WORK/nc_cfg/$c.yml"
    "$WORK/banbot_new" backtest "${common[@]}" --config "$WORK/nc_cfg/$c.yml" --config "$WORK/db_new.yml" --net-off --out "$WORK/nc_$c" >/dev/null 2>"$WORK/nc_$c.err" || echo "no-compat $c failed, see $WORK/nc_$c.err"
    echo "== $c (old engine v0.9.7 vs the new engine without bt_compat)" >> "$WORK/report_nocompat.txt"
    "$WORK/banbot_tool" tool compare-orders --json "$WORK/o_$c" "$WORK/nc_$c" > "$WORK/nc_cmp_$c.json" 2>/dev/null || true
    python3 -I "$HERE/nocompat_summary.py" "$WORK/nc_cmp_$c.json" "$WORK/o_$c/detail.json" "$WORK/nc_$c/detail.json" >> "$WORK/report_nocompat.txt"
  done
  cat "$WORK/report_nocompat.txt"
fi
