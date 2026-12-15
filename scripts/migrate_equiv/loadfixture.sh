#!/usr/bin/env bash
# Load the bundled fixture bars (strat/migrate/testdata/equiv/data/bars.csv.gz) into a v0.9.x-schema database,
# replacing every kline and sranges row, so the old engine backtests on exactly the bars the CI test uses.
#   loadfixture.sh DST_URL
# DST must hold the old schema and the exsymbol rows of BTC/ETH/SOL (one old-engine run on it creates both).
set -euo pipefail
DST="$1"
HERE="$(cd "$(dirname "$0")" && pwd)"
CSV="$HERE/../../strat/migrate/testdata/equiv/data/bars.csv.gz"
f=$(mktemp)
gzip -dc "$CSV" > "$f"
for tf in 15m 1h 1d; do
  psql "$DST" -X -q -c "truncate kline_$tf"
done
psql "$DST" -X -q -c "truncate sranges"
psql "$DST" -X -q -v ON_ERROR_STOP=1 <<SQL
create temp table stage (exchange text, market text, symbol text, tf text, time bigint, open float8, high float8, low float8, close float8, volume float8, quote float8, buy_volume float8, trade_num bigint);
\\copy stage from '$f' csv
$(for tf in 15m 1h 1d; do ms=$(python3 -I -c "print({'15m':900000,'1h':3600000,'1d':86400000}['$tf'])"); cat <<Q
insert into kline_$tf (sid,time,open,high,low,close,volume,quote,buy_volume,trade_num)
 select e.id,s.time,s.open,s.high,s.low,s.close,s.volume,s.quote,s.buy_volume,s.trade_num from stage s join exsymbol e on e.exchange=s.exchange and e.market=s.market and e.symbol=s.symbol where s.tf='$tf';
insert into sranges (sid,tbl,timeframe,start_ms,stop_ms,has_data)
 select k.sid,'kline_$tf','$tf',min(k.time),max(k.time)+$ms,true from kline_$tf k group by k.sid;
Q
done)
SQL
rm -f "$f"
