-- TimescaleDB schema migrations for banbot v0.3+.
-- Each migration section starts with a numeric version marker comment.
-- Migrations are applied in a transaction with schema_migrations version tracking.

-- version 1
DO $$
BEGIN
    IF EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conname = 'ix_exsymbol_unique'
    ) THEN
        ALTER TABLE exsymbol DROP CONSTRAINT ix_exsymbol_unique;
    END IF;
END
$$;

DELETE FROM exsymbol a
USING exsymbol b
WHERE a.exchange = b.exchange
  AND a.market = b.market
  AND a.symbol = b.symbol
  AND a.id > b.id;

CREATE UNIQUE INDEX IF NOT EXISTS ix_exsymbol_unique
    ON exsymbol (exchange, market, symbol);

-- version 2
DO $$
BEGIN
    IF EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conname = 'ix_exsymbol_unique'
    ) THEN
        ALTER TABLE exsymbol DROP CONSTRAINT ix_exsymbol_unique;
    END IF;
END
$$;

DELETE FROM exsymbol a
USING exsymbol b
WHERE a.exchange = b.exchange
  AND a.market = b.market
  AND a.symbol = b.symbol
  AND a.id > b.id;

CREATE UNIQUE INDEX IF NOT EXISTS ix_exsymbol_unique
    ON exsymbol (exchange, market, symbol);

-- version 3
DO $$
BEGIN
    IF EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conname = 'ix_exsymbol_unique'
    ) THEN
        ALTER TABLE exsymbol DROP CONSTRAINT ix_exsymbol_unique;
    END IF;
END
$$;

CREATE UNIQUE INDEX IF NOT EXISTS ix_exsymbol_unique
    ON exsymbol (exchange, market, symbol);

-- version 4
ALTER TABLE exsymbol
    ADD COLUMN IF NOT EXISTS agg_rules text NOT NULL DEFAULT '';

-- version 5
ALTER TABLE exsymbol
    ADD COLUMN IF NOT EXISTS agg_rules text NOT NULL DEFAULT '';

-- version 6
DO $$
BEGIN
    IF EXISTS (
        SELECT 1
        FROM information_schema.columns
        WHERE table_schema = 'public'
          AND table_name = 'calendars'
          AND column_name = 'name'
    ) AND NOT EXISTS (
        SELECT 1
        FROM information_schema.columns
        WHERE table_schema = 'public'
          AND table_name = 'calendars'
          AND column_name = 'market'
    ) THEN
        ALTER TABLE public.calendars RENAME COLUMN name TO market;
    END IF;
END
$$;

CREATE INDEX IF NOT EXISTS idx_calendars_market
    ON public.calendars (market);

CREATE UNIQUE INDEX IF NOT EXISTS idx_calendars_market_start
    ON public.calendars (market, start_ms);

CREATE UNIQUE INDEX IF NOT EXISTS idx_adj_factors_sid_sub_start
    ON public.adj_factors (sid, sub_id, start_ms);

CREATE UNIQUE INDEX IF NOT EXISTS ins_kline_sid_tf_pkey
    ON public.ins_kline (sid, timeframe);

-- version 7
DO $$
DECLARE
    target_table text;
BEGIN
    FOREACH target_table IN ARRAY ARRAY[
        'kline_1m', 'kline_5m', 'kline_15m', 'kline_1h', 'kline_1d', 'kline_un'
    ] LOOP
        -- The kline_<tf> tables exist only on databases created before the bar families.
        CONTINUE WHEN to_regclass('public.' || quote_ident(target_table)) IS NULL;
        IF EXISTS (
            SELECT 1
            FROM information_schema.columns c
            WHERE c.table_schema = 'public'
              AND c.table_name = target_table
              AND c.column_name = 'info'
        ) AND NOT EXISTS (
            SELECT 1
            FROM information_schema.columns c
            WHERE c.table_schema = 'public'
              AND c.table_name = target_table
              AND c.column_name = 'buy_volume'
        ) THEN
            EXECUTE format(
                'ALTER TABLE public.%I RENAME COLUMN info TO buy_volume',
                target_table
            );
        END IF;

        EXECUTE format(
            'ALTER TABLE public.%I ADD COLUMN IF NOT EXISTS quote float8 NOT NULL DEFAULT 0',
            target_table
        );
        EXECUTE format(
            'ALTER TABLE public.%I ADD COLUMN IF NOT EXISTS buy_volume float8 NOT NULL DEFAULT 0',
            target_table
        );
        EXECUTE format(
            'ALTER TABLE public.%I ADD COLUMN IF NOT EXISTS trade_num int8 NOT NULL DEFAULT 0',
            target_table
        );

        IF target_table = 'kline_un' THEN
            EXECUTE format(
                'ALTER TABLE public.%I ADD COLUMN IF NOT EXISTS expire_ms int8 NOT NULL DEFAULT 0',
                target_table
            );
        END IF;
    END LOOP;
END
$$;

-- version 8
DO $$
DECLARE
    target_table text;
BEGIN
    FOREACH target_table IN ARRAY ARRAY[
        'kline_1m', 'kline_5m', 'kline_15m', 'kline_1h', 'kline_1d', 'kline_un'
    ] LOOP
        -- The kline_<tf> tables exist only on databases created before the bar families.
        CONTINUE WHEN to_regclass('public.' || quote_ident(target_table)) IS NULL;
        EXECUTE format(
            'ALTER TABLE public.%I ALTER COLUMN buy_volume SET DEFAULT 0',
            target_table
        );
    END LOOP;
END
$$;

-- version 9
-- Instrument ids are no longer allocated from a sequence on the exchange-symbol table (the instrument master
-- owns the sid sequence). Kept as a numbered no-op so that the numbers of the later steps stay stable.
SELECT 1;

-- version 10
-- Trading calendars (see orm/calendar_store.go): one row per (calendar_id, trading_day) with its sessions as
-- a JSON array of {kind,start,end} in UTC ms, and one coverage row per calendar.
CREATE TABLE IF NOT EXISTS public.calendar_day
(
    calendar_id varchar(64) NOT NULL,
    trading_day int4        NOT NULL,
    sessions    text        NOT NULL,
    half_day    boolean     NOT NULL DEFAULT false,
    CONSTRAINT calendar_day_pkey PRIMARY KEY (calendar_id, trading_day)
);

CREATE TABLE IF NOT EXISTS public.calendar_cov
(
    calendar_id varchar(64) NOT NULL PRIMARY KEY,
    tz          varchar(64) NOT NULL,
    from_day    int4        NOT NULL,
    to_day      int4        NOT NULL,
    source      varchar(16) NOT NULL,
    template    text        NOT NULL DEFAULT '',
    updated_ms  int8        NOT NULL DEFAULT 0
);

-- version 11
-- Instrument master (see orm/instrument_store.go): instrument is the keyed current table, instrument_ver its
-- history of versions, symbol_alias the ids of other sources. ts is the version time in UTC microseconds.
-- (No comment line may start with the version marker words: the file is split on them.)
CREATE SEQUENCE IF NOT EXISTS public.instrument_sid_seq AS integer;

CREATE TABLE IF NOT EXISTS public.instrument
(
    sid            int4         NOT NULL PRIMARY KEY DEFAULT nextval('public.instrument_sid_seq'::regclass),
    ts             int8         NOT NULL DEFAULT 0,
    symbol         varchar(80)  NOT NULL,
    scope          varchar(50)  NOT NULL,
    asset          varchar(16)  NOT NULL DEFAULT 'crypto',
    kind           varchar(16)  NOT NULL DEFAULT 'spot',
    inverse        boolean      NOT NULL DEFAULT false,
    product        varchar(50)  NOT NULL DEFAULT '',
    base           varchar(50)  NOT NULL DEFAULT '',
    quote          varchar(50)  NOT NULL DEFAULT '',
    settle         varchar(50)  NOT NULL DEFAULT '',
    multiplier     float8       NOT NULL DEFAULT 0,
    tick           float8       NOT NULL DEFAULT 0,
    tick_ladder    text         NOT NULL DEFAULT '',
    lot            float8       NOT NULL DEFAULT 0,
    min_qty        float8       NOT NULL DEFAULT 0,
    fractional     boolean      NOT NULL DEFAULT false,
    margin_rate    float8       NOT NULL DEFAULT 0,
    max_leverage   float8       NOT NULL DEFAULT 0,
    maker          float8       NOT NULL DEFAULT 0,
    taker          float8       NOT NULL DEFAULT 0,
    list_ms        int8         NOT NULL DEFAULT 0,
    delist_ms      int8         NOT NULL DEFAULT 0,
    expiry         int8         NOT NULL DEFAULT 0,
    strike         float8       NOT NULL DEFAULT 0,
    opt_type       varchar(16)  NOT NULL DEFAULT '',
    underlying_sid int4         NOT NULL DEFAULT 0,
    calendar_id    varchar(64)  NOT NULL DEFAULT '',
    tz             varchar(64)  NOT NULL DEFAULT '',
    status         varchar(16)  NOT NULL DEFAULT '',
    rule_overrides text         NOT NULL DEFAULT '',
    combined       boolean      NOT NULL DEFAULT false,
    agg_rules      text         NOT NULL DEFAULT '',
    rules          text         NOT NULL DEFAULT '',
    fees           text         NOT NULL DEFAULT '',
    margin         text         NOT NULL DEFAULT '',
    CONSTRAINT instrument_scope_symbol UNIQUE (scope, symbol)
);

ALTER SEQUENCE public.instrument_sid_seq OWNED BY public.instrument.sid;

CREATE TABLE IF NOT EXISTS public.instrument_ver
(
    LIKE public.instrument INCLUDING DEFAULTS,
    is_deleted boolean NOT NULL DEFAULT false,
    CONSTRAINT instrument_ver_pkey PRIMARY KEY (sid, ts)
);
ALTER TABLE public.instrument_ver ALTER COLUMN sid DROP DEFAULT;

CREATE TABLE IF NOT EXISTS public.symbol_alias
(
    source   varchar(64)  NOT NULL,
    raw_id   varchar(128) NOT NULL,
    start_ms int8         NOT NULL DEFAULT 0,
    sid      int4         NOT NULL,
    end_ms   int8         NOT NULL DEFAULT 0,
    CONSTRAINT symbol_alias_pkey PRIMARY KEY (source, raw_id, start_ms)
);
CREATE INDEX IF NOT EXISTS idx_symbol_alias_sid ON public.symbol_alias USING btree (sid);

-- Carry the sids of the former exsymbol catalog over so stored series keep their owner. Old rows know neither
-- currencies nor rule facts: the next market sync of any run completes them as a new version
-- (Catalog.completeVenueMaster) and finds the instrument through its venue alias even when its scope becomes the
-- listing MIC.
INSERT INTO public.instrument (sid, symbol, scope, kind, inverse, list_ms, delist_ms, combined, agg_rules)
SELECT id, symbol, CASE WHEN exg_real = '' THEN exchange ELSE exg_real END,
       CASE WHEN market = 'option' THEN 'option' WHEN market IN ('linear', 'inverse') THEN 'perp' ELSE 'spot' END,
       market = 'inverse', list_ms, delist_ms, combined, agg_rules
FROM public.exsymbol
-- Instruments are identified by (scope, symbol), without the market. Where a spot and a contract row share one, the
-- row whose market matches its symbol (contracts carry ':') keeps it, not one written with the wrong market.
ORDER BY (market = 'spot') <> (position(':' in symbol) = 0), id
ON CONFLICT DO NOTHING;

INSERT INTO public.instrument_ver
SELECT i.*, false FROM public.instrument i
ON CONFLICT DO NOTHING;

INSERT INTO public.symbol_alias (source, raw_id, start_ms, sid, end_ms)
SELECT e.exchange, e.symbol, 0, e.id, 0
FROM public.exsymbol e JOIN public.instrument i ON i.sid = e.id
ON CONFLICT DO NOTHING;

-- also past the rows left out above: their stored series must never come under a new instrument
SELECT setval(
    'public.instrument_sid_seq'::regclass,
    COALESCE((SELECT max(id)::bigint FROM (SELECT sid AS id FROM public.instrument UNION ALL SELECT id FROM public.exsymbol) s), 1),
    (SELECT count(*) > 0 FROM public.instrument)
);

-- version 12
-- The open/close range table calendars is replaced by calendar_day and calendar_cov (version 10).
DROP TABLE IF EXISTS public.calendars;

-- version 13
-- Bar table families: kline_<tf> becomes bar_crypto_<tf> and the tbl values of sranges follow. The work is the Go
-- hook of this section (pgMigrationHooks in orm/bar_schema.go), run in this migration's transaction. The tables
-- of the other families are created by the bar table pass that runs at every schema setup.
SELECT 1;

-- (The bar table step of P5-1 is numbered 13 and must be inserted ABOVE this line: steps run in file order.)

-- version 14
-- Adjustment (see orm/adj_factor_store.go, orm/corp_action_store.go). adj_factors.factor is now the cumulative
-- backward price factor and share the cumulative share factor. Rows written before this step hold ratios between
-- adjacent segments, which the new readers would misread, so they are removed: factors are derived data and are
-- rebuilt by the next sync. corp_action has one row per corporate action; is_deleted marks a removed action.
ALTER TABLE public.adj_factors ADD COLUMN IF NOT EXISTS share float8 NOT NULL DEFAULT 1;

DELETE FROM public.adj_factors;

CREATE TABLE IF NOT EXISTS public.corp_action
(
    sid        int4        NOT NULL,
    ex_ms      int8        NOT NULL,
    type       varchar(16) NOT NULL,
    ratio      float8      NOT NULL DEFAULT 0,
    cash       float8      NOT NULL DEFAULT 0,
    currency   varchar(16) NOT NULL DEFAULT '',
    pay_ms     int8        NOT NULL DEFAULT 0,
    is_deleted boolean     NOT NULL DEFAULT false,
    PRIMARY KEY (sid, ex_ms, type)
);

-- version 15
-- exsymbol is only read by the carry-over into the instrument master; nothing allocates ids on it any more, so
-- the id sequence that step 9 used to create (it still exists on databases migrated by it) is removed.
ALTER TABLE public.exsymbol ALTER COLUMN id DROP DEFAULT;

DROP SEQUENCE IF EXISTS public.exsymbol_sid_seq;

-- version 16
-- Step 11 was corrected after it shipped, so databases that ran the earlier text are brought up to it: the
-- instrument sid sequence moves past every exsymbol id, so that the stored series of a row the carry-over left out
-- never comes under a new instrument. Such rows are reported by the runner after the step (see base.go).
SELECT setval(
    'public.instrument_sid_seq'::regclass,
    GREATEST((SELECT last_value FROM public.instrument_sid_seq),
             COALESCE((SELECT max(id)::bigint FROM public.exsymbol), 1),
             COALESCE((SELECT max(sid)::bigint FROM public.instrument), 1)),
    (SELECT count(*) > 0 FROM public.instrument) OR (SELECT count(*) > 0 FROM public.exsymbol)
);
