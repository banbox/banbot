-- QuestDB schema migrations.
-- Each migration section starts with: -- version <n>

-- version 1
-- Base schema (idempotent upsert-by-(sid,ts) tables in QuestDB)

-- The bar tables bar_<family>_<tf> are not declared here: their DDL is generated from the family registry
-- (orm/bar_family.go, orm/bar_schema.go) and ensured at every startup. The former kline_<tf> tables were created
-- by this section.

-- version 3
-- Migrate relational metadata from SQLite (banpub.db) to QuestDB.
-- All tables use WAL + DEDUP UPSERT for concurrent-safe append-only writes.
-- Logical deletion (is_deleted=true) replaces physical DELETE.

CREATE TABLE IF NOT EXISTS exsymbol_q (
  sid        INT,
  ts         TIMESTAMP,
  exchange   SYMBOL,
  exg_real   SYMBOL,
  market     SYMBOL,
  symbol     SYMBOL,
  combined   BOOLEAN,
  list_ms    LONG,
  delist_ms  LONG,
  is_deleted BOOLEAN
) TIMESTAMP(ts) PARTITION BY YEAR WAL
DEDUP UPSERT KEYS(sid, ts);

CREATE TABLE IF NOT EXISTS adj_factors_q (
  ts         TIMESTAMP,
  sid        INT,
  sub_id     INT,
  start_ms   LONG,
  factor     DOUBLE,
  is_deleted BOOLEAN
) TIMESTAMP(ts) PARTITION BY MONTH WAL
DEDUP UPSERT KEYS(sid, sub_id, start_ms, ts);

CREATE TABLE IF NOT EXISTS sranges_q (
  sid        INT,
  ts         TIMESTAMP,
  tbl        SYMBOL,
  timeframe  SYMBOL,
  start_ms   LONG,
  stop_ms    LONG,
  has_data   BOOLEAN,
  is_deleted BOOLEAN
) TIMESTAMP(ts) PARTITION BY MONTH WAL
DEDUP UPSERT KEYS(sid, tbl, timeframe, start_ms, ts);

CREATE TABLE IF NOT EXISTS ins_kline_q (
  sid        INT,
  timeframe  SYMBOL,
  ts         TIMESTAMP,
  start_ms   LONG,
  stop_ms    LONG,
  is_deleted BOOLEAN
) TIMESTAMP(ts) PARTITION BY DAY WAL
DEDUP UPSERT KEYS(sid, timeframe, ts);

CREATE TABLE IF NOT EXISTS kline_un_q (
  sid        INT,
  timeframe  SYMBOL,
  ts         TIMESTAMP,
  bar_ts     TIMESTAMP,
  stop_ms    LONG,
  expire_ms  LONG,
  open       DOUBLE,
  high       DOUBLE,
  low        DOUBLE,
  close      DOUBLE,
  volume     DOUBLE,
  quote      DOUBLE,
  buy_volume DOUBLE,
  trade_num  LONG,
  is_deleted BOOLEAN
) TIMESTAMP(ts) PARTITION BY MONTH WAL
DEDUP UPSERT KEYS(sid, timeframe, ts);

-- Trading calendars (see orm/calendar_store.go). Added after version 5 shipped: existing databases get these
-- tables from the CREATE TABLE IF NOT EXISTS pass that runs at every startup, so no version step is needed.
-- calendar_day_q: one row version per (calendar_id, trading_day). sessions is a JSON array of
-- {kind,start,end} in UTC ms. A removed day is a tombstone version. (Comments here must not contain a
-- semicolon: statements are split on it.)
CREATE TABLE IF NOT EXISTS calendar_day_q (
  ts          TIMESTAMP,
  calendar_id SYMBOL,
  trading_day INT,
  sessions    STRING,
  half_day    BOOLEAN,
  is_deleted  BOOLEAN
) TIMESTAMP(ts) PARTITION BY YEAR WAL
DEDUP UPSERT KEYS(calendar_id, trading_day, ts);

-- calendar_cov_q: one row version per calendar: the inclusive YYYYMMDD range the day list is complete for.
CREATE TABLE IF NOT EXISTS calendar_cov_q (
  ts          TIMESTAMP,
  calendar_id SYMBOL,
  tz          SYMBOL,
  from_day    INT,
  to_day      INT,
  source      SYMBOL,
  template    STRING,
  updated_ms  LONG,
  is_deleted  BOOLEAN
) TIMESTAMP(ts) PARTITION BY YEAR WAL
DEDUP UPSERT KEYS(calendar_id, ts);

-- version 4
ALTER TABLE exsymbol_q ADD COLUMN agg_rules STRING;

-- version 5
-- Old rows keep NULL bar_ts and readers fall back to the original ts.
-- New rows use ts exclusively for append-only metadata versions.
ALTER TABLE kline_un_q ADD COLUMN bar_ts TIMESTAMP;

-- version 6
-- Instrument master (see orm/instrument_store.go). instrument_q keeps every version (sid, ts) and is read with
-- LATEST BY sid, and it is never compacted. symbol_alias_q is versioned per (source, raw_id, start_ms).
CREATE TABLE IF NOT EXISTS instrument_q (
  sid            INT,
  ts             TIMESTAMP,
  symbol         SYMBOL,
  scope          SYMBOL,
  asset          SYMBOL,
  kind           SYMBOL,
  inverse        BOOLEAN,
  product        SYMBOL,
  base           SYMBOL,
  quote          SYMBOL,
  settle         SYMBOL,
  multiplier     DOUBLE,
  tick           DOUBLE,
  tick_ladder    STRING,
  lot            DOUBLE,
  min_qty        DOUBLE,
  fractional     BOOLEAN,
  margin_rate    DOUBLE,
  max_leverage   DOUBLE,
  maker          DOUBLE,
  taker          DOUBLE,
  list_ms        LONG,
  delist_ms      LONG,
  expiry         LONG,
  strike         DOUBLE,
  opt_type       SYMBOL,
  underlying_sid INT,
  calendar_id    SYMBOL,
  tz             SYMBOL,
  status         SYMBOL,
  rule_overrides STRING,
  combined       BOOLEAN,
  agg_rules      STRING,
  rules          STRING,
  fees           STRING,
  margin         STRING,
  is_deleted     BOOLEAN
) TIMESTAMP(ts) PARTITION BY YEAR WAL
DEDUP UPSERT KEYS(sid, ts);

CREATE TABLE IF NOT EXISTS symbol_alias_q (
  ts         TIMESTAMP,
  source     SYMBOL,
  raw_id     STRING,
  start_ms   LONG,
  sid        INT,
  end_ms     LONG,
  is_deleted BOOLEAN
) TIMESTAMP(ts) PARTITION BY YEAR WAL
DEDUP UPSERT KEYS(source, raw_id, start_ms, ts);

-- Carry the sids of the former exsymbol_q catalog over, version by version, so stored series keep their owner.
-- Old rows know neither currencies nor rule facts: the next market sync of any run completes them
-- (Catalog.completeVenueMaster) and finds the instrument through its venue alias even when its scope becomes the
-- listing MIC. Both inserts are idempotent (dedup keys) and the runner waits for their WAL to apply.
INSERT INTO instrument_q (sid, ts, symbol, scope, asset, kind, inverse, list_ms, delist_ms, combined, agg_rules, is_deleted)
SELECT sid, ts, symbol,
       CASE WHEN exg_real IS NULL OR exg_real = '' THEN exchange ELSE exg_real END,
       'crypto',
       CASE WHEN market = 'option' THEN 'option' WHEN market = 'linear' OR market = 'inverse' THEN 'perp' ELSE 'spot' END,
       market = 'inverse', list_ms, delist_ms, combined, agg_rules, is_deleted
FROM exsymbol_q;

INSERT INTO symbol_alias_q (ts, source, raw_id, start_ms, sid, end_ms, is_deleted)
SELECT ts, exchange, symbol, 0, sid, 0, false
FROM (SELECT * FROM exsymbol_q LATEST BY sid)
WHERE coalesce(is_deleted, false) = false;

-- version 7
-- The open/close range table calendars_q is replaced by calendar_day_q and calendar_cov_q. Its CREATE statement
-- is gone from version 3 above, because every CREATE TABLE IF NOT EXISTS of this file runs at each startup.
DROP TABLE IF EXISTS calendars_q;

-- version 8
-- Bar table families: kline_<tf> becomes bar_crypto_<tf> and the tbl values of sranges_q follow. The work is the
-- Go hook of this section (questMigrationHooks in orm/bar_schema.go), which waits for WAL visibility and
-- verifies the renamed tables before this marker is recorded.

-- (The bar table step of P5-1 is numbered 8 and must be inserted ABOVE this line: steps run in file order.)

-- version 9
-- Adjustment (see orm/adj_factor_store.go, orm/corp_action_store.go). adj_factors_q.factor is now the cumulative
-- backward price factor and share the cumulative share factor. Rows written before this step hold ratios between
-- adjacent segments, which the new readers would misread, so they are removed: factors are derived data and are
-- rebuilt by the next sync. corp_action_q keeps every version of a corporate action (sid, ex_ms, type) and is read
-- with LATEST BY, a removed action is a tombstone version, and the table is never compacted.
ALTER TABLE adj_factors_q ADD COLUMN share DOUBLE;

TRUNCATE TABLE adj_factors_q;

CREATE TABLE IF NOT EXISTS corp_action_q (
  ts         TIMESTAMP,
  sid        INT,
  ex_ms      LONG,
  type       SYMBOL,
  ratio      DOUBLE,
  cash       DOUBLE,
  currency   SYMBOL,
  pay_ms     LONG,
  is_deleted BOOLEAN
) TIMESTAMP(ts) PARTITION BY YEAR WAL
DEDUP UPSERT KEYS(sid, ex_ms, type, ts);
