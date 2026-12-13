#!/usr/bin/env bash
# Roll the schema of a database that a v1 banbot migrated back to the shape the v0.9.x binary reads.
#
# Usage: db_rollback_0_4.sh --backend timescale|questdb [--apply] [--reset-adj-factors] [--force]
#
# The connection URL is read from $BANBOT_DB_URL (never from an argument, so it stays out of the process list
# and the shell history). The script prints the SQL it would run; --apply runs it (TimescaleDB inside one
# transaction). It needs psql on the PATH; QuestDB is reached through its PG wire port (8812).
#
# What it reverses (see the rollback guide of the upgrade page):
#   bar_crypto_<tf>      -> kline_<tf> (1m 5m 15m 1h 1d), table names in sranges / sranges_q rewritten back
#   calendars / calendars_q  recreated empty (the old binary refills it)
#   exsymbol id default  restored (TimescaleDB), exsymbol_sid_seq recreated
#   schema_migrations    markers of the new versions removed (TimescaleDB > 9, QuestDB > 5), so a later
#                        upgrade runs those steps again
#   adj_factors          with --reset-adj-factors: all rows removed; rebuild them with the old binary:
#                        banbot kline adj-calc --pairs <symbols>
# It cannot restore rows the upgrade deleted (adj_factors, calendars): restore a backup for those.
set -euo pipefail

backend=""
apply=0
reset_adj=0
force=0
while [[ $# -gt 0 ]]; do
	case $1 in
	--backend) backend=${2:-}; shift 2 ;;
	--apply) apply=1; shift ;;
	--reset-adj-factors) reset_adj=1; shift ;;
	--force) force=1; shift ;;
	-h | --help) sed -n '2,21p' "$0"; exit 0 ;;
	*) echo "unknown argument: $1" >&2; exit 2 ;;
	esac
done
[[ $backend == timescale || $backend == questdb ]] || { echo "--backend timescale|questdb is required" >&2; exit 2; }
[[ -n ${BANBOT_DB_URL:-} ]] || { echo "set BANBOT_DB_URL to the database URL" >&2; exit 2; }
command -v psql >/dev/null || { echo "psql is required" >&2; exit 2; }

tfs=(1m 5m 15m 1h 1d)
psql_run() { psql "$BANBOT_DB_URL" -X -q -v ON_ERROR_STOP=1 -At "$@"; }

timescale_sql() {
	for tf in "${tfs[@]}"; do
		cat <<SQL
DO \$\$
BEGIN
  IF to_regclass('public.bar_crypto_$tf') IS NOT NULL AND to_regclass('public.kline_$tf') IS NULL THEN
    ALTER TABLE public.bar_crypto_$tf RENAME TO kline_$tf;
    ALTER INDEX IF EXISTS public.bar_crypto_${tf}_sid_idx RENAME TO kline_${tf}_sid_idx;
    ALTER INDEX IF EXISTS public.bar_crypto_${tf}_sid_time_pkey RENAME TO kline_${tf}_sid_time_pkey;
  END IF;
END
\$\$;
UPDATE public.sranges SET tbl = 'kline_$tf' WHERE tbl = 'bar_crypto_$tf';
SQL
	done
	cat <<'SQL'
CREATE TABLE IF NOT EXISTS public.calendars (
  id SERIAL NOT NULL PRIMARY KEY, market varchar(50) NOT NULL, start_ms int8 NOT NULL, stop_ms int8 NOT NULL);
CREATE INDEX IF NOT EXISTS idx_calendars_market ON public.calendars (market);
CREATE UNIQUE INDEX IF NOT EXISTS idx_calendars_market_start ON public.calendars (market, start_ms);
CREATE SEQUENCE IF NOT EXISTS public.exsymbol_sid_seq AS integer;
SELECT setval('public.exsymbol_sid_seq'::regclass,
  GREATEST(COALESCE((SELECT max(id)::bigint FROM public.exsymbol), 1), COALESCE((SELECT max(sid)::bigint FROM public.instrument), 1)),
  true);
ALTER TABLE public.exsymbol ALTER COLUMN id SET DEFAULT nextval('public.exsymbol_sid_seq'::regclass);
ALTER SEQUENCE public.exsymbol_sid_seq OWNED BY public.exsymbol.id;
DELETE FROM public.schema_migrations WHERE version > 9;
SQL
	if ((reset_adj)); then echo "DELETE FROM public.adj_factors;"; fi
}

questdb_sql() {
	for tf in "${tfs[@]}"; do
		echo "RENAME TABLE bar_crypto_$tf TO kline_$tf;"
		echo "UPDATE sranges_q SET tbl = 'kline_$tf' WHERE tbl = 'bar_crypto_$tf';"
	done
	cat <<'SQL'
CREATE TABLE IF NOT EXISTS calendars_q (
  ts TIMESTAMP, market SYMBOL, start_ms LONG, stop_ms LONG, is_deleted BOOLEAN
) TIMESTAMP(ts) PARTITION BY YEAR WAL DEDUP UPSERT KEYS(market, start_ms, ts);
SQL
	if ((reset_adj)); then echo "TRUNCATE TABLE adj_factors_q;"; fi
}

# Refuse when the new version registered instruments the old catalog does not know: the old binary would not
# find their series. A backup restore is the only complete rollback then.
check_instruments() {
	local missing
	if [[ $backend == timescale ]]; then
		missing=$(psql_run -c "SELECT count(*) FROM public.instrument i WHERE NOT EXISTS (SELECT 1 FROM public.exsymbol e WHERE e.id = i.sid)")
	else
		missing=$(psql_run -c "SELECT count(*) FROM (SELECT * FROM instrument_q LATEST BY sid) i LEFT JOIN (SELECT * FROM exsymbol_q LATEST BY sid) e ON e.sid = i.sid WHERE e.sid IS NULL")
	fi
	if [[ $missing != 0 ]] && ((!force)); then
		echo "$missing instruments exist only in the new catalog; the old binary cannot read their series." >&2
		echo "Restore the backup taken before the upgrade, or pass --force to roll back the rest anyway." >&2
		exit 3
	fi
}

if [[ $backend == timescale ]]; then sql=$(timescale_sql); else sql=$(questdb_sql); fi
if ((!apply)); then
	echo "-- dry run: nothing was executed; pass --apply to run it"
	if [[ $backend == timescale ]]; then echo "BEGIN;"; fi
	echo "$sql"
	if [[ $backend == timescale ]]; then echo "COMMIT;"; fi
	[[ $backend == questdb ]] && echo "-- then rebuild schema_migrations without the new markers (see the rollback guide; QuestDB cannot DELETE)"
	exit 0
fi

check_instruments
if [[ $backend == timescale ]]; then
	echo "$sql" | psql "$BANBOT_DB_URL" -X -q -v ON_ERROR_STOP=1 -1 -f -
else
	echo "$sql" | psql "$BANBOT_DB_URL" -X -q -v ON_ERROR_STOP=0 -f -
	# sranges_q is a WAL table: the UPDATEs above are applied asynchronously. Wait until no row names a bar table
	# any more before the version markers are touched; on a timeout stop and keep everything as it is.
	left=1
	for _ in $(seq 1 60); do
		left=$(psql_run -c "SELECT count(*) FROM sranges_q WHERE tbl LIKE 'bar_crypto_%'")
		[[ $left == 0 ]] && break
		sleep 1
	done
	if [[ $left != 0 ]]; then
		echo "sranges_q still shows $left rows of bar_crypto_* after 60s: rerun the script later; nothing was dropped" >&2
		exit 4
	fi
	# schema_migrations is a plain (non-WAL) table: its rewrite is visible at once. Drop the old table only after
	# the copy shows exactly the rows below version 6.
	psql_run -c "DROP TABLE IF EXISTS schema_migrations_rb" >/dev/null
	psql_run -c "CREATE TABLE schema_migrations_rb AS (SELECT * FROM schema_migrations WHERE version <= 5 ORDER BY applied_ts) TIMESTAMP(applied_ts) PARTITION BY DAY" >/dev/null
	want=$(psql_run -c "SELECT count(*) FROM schema_migrations WHERE version <= 5")
	have=$(psql_run -c "SELECT count(*) FROM schema_migrations_rb")
	if [[ $want != "$have" ]]; then
		echo "schema_migrations copy has $have rows, expected $want: nothing was dropped" >&2
		exit 4
	fi
	psql_run -c "DROP TABLE schema_migrations" >/dev/null
	psql_run -c "RENAME TABLE schema_migrations_rb TO schema_migrations" >/dev/null
fi
echo "rolled back; start the old binary. Rebuild adjustment factors with: banbot kline adj-calc --pairs <symbols>"
