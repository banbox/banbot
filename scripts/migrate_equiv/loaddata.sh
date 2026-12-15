#!/usr/bin/env bash
# Copy a window of klines from a v0.9.x-schema database into another v0.9.x-schema database (by symbol, ids differ).
#   loaddata.sh SRC_URL DST_URL FROM_MS TO_MS "SYM,SYM,..." "1m 5m 15m 1h 1d"
# DST must already hold the old schema (run one old-engine backtest on it) and the symbols' exsymbol rows.
set -euo pipefail
SRC="$1"; DST="$2"; FROM="$3"; TO="$4"; SYMS="$5"; TFS="$6"
INLIST=$(echo "$SYMS" | awk -F, '{for(i=1;i<=NF;i++) printf "%s'"'"'%s'"'"'", (i>1?",":""), $i}')
for tf in $TFS; do
  f=$(mktemp)
  psql "$SRC" -X -q -c "\\copy (select e.exchange, e.market, e.symbol, k.time,k.open,k.high,k.low,k.close,k.volume,k.quote,k.buy_volume,k.trade_num from kline_$tf k join exsymbol e on e.id=k.sid where e.market='linear' and e.exchange='binance' and e.symbol in ($INLIST) and k.time>=$FROM and k.time<$TO) to '$f' csv"
  psql "$DST" -X -q -v ON_ERROR_STOP=1 <<SQL
create temp table stage_$tf (exchange text, market text, symbol text, time bigint, open float8, high float8, low float8, close float8, volume float8, quote float8, buy_volume float8, trade_num bigint);
\\copy stage_$tf from '$f' csv
insert into kline_$tf (sid,time,open,high,low,close,volume,quote,buy_volume,trade_num)
 select e.id,s.time,s.open,s.high,s.low,s.close,s.volume,s.quote,s.buy_volume,s.trade_num from stage_$tf s join exsymbol e on e.exchange=s.exchange and e.market=s.market and e.symbol=s.symbol on conflict do nothing;
insert into sranges (sid,tbl,timeframe,start_ms,stop_ms,has_data)
 select k.sid,'kline_$tf','$tf',min(k.time),max(k.time)+$(python3 -I -c "
m={'1m':60000,'5m':300000,'15m':900000,'1h':3600000,'1d':86400000}; print(m['$tf'])"),true from kline_$tf k group by k.sid on conflict do nothing;
SQL
  rm -f "$f"
done
