-- Read-only: bar ranges recorded as "asked, no data" (sranges.has_data = false) and the evidence about each.
-- TimescaleDB/PostgreSQL market database only. Verdicts and the repair procedure:
-- doc/project/02_data_storage.md, "误记的空区间".
--
--   psql -X -d <market db> -f scripts/sql/detect_false_empty_ranges.sql
--   psql -X -d <market db> -v min_ms=3600000 -f ...   (default 86400000: spans shorter than a day are skipped)
\if :{?min_ms}
\else
\set min_ms 86400000
\endif
BEGIN TRANSACTION READ ONLY;
WITH empty AS (
    SELECT sid, tbl, timeframe, start_ms, stop_ms
    FROM sranges
    WHERE NOT has_data AND tbl LIKE 'bar\_%' AND tbl NOT LIKE 'bar\_enrich:%' AND stop_ms - start_ms >= :min_ms
), evidence AS (
    SELECT e.*, i.scope, i.kind, i.symbol, i.list_ms, i.delist_ms,
        -- the same instrument has bars inside the span, at another timeframe
        (SELECT COALESCE(max(LEAST(o.stop_ms, e.stop_ms) - GREATEST(o.start_ms, e.start_ms)), 0) FROM sranges o
          WHERE o.sid = e.sid AND o.tbl LIKE 'bar\_%' AND o.tbl NOT LIKE 'bar\_enrich:%' AND o.timeframe <> e.timeframe
            AND o.has_data AND o.start_ms < e.stop_ms AND o.stop_ms > e.start_ms) AS own_overlap_ms,
        -- other instruments of the same venue and kind that have bars inside the span
        (SELECT count(DISTINCT p.sid) FROM sranges p JOIN instrument pi ON pi.sid = p.sid
          WHERE p.sid <> e.sid AND pi.scope = i.scope AND pi.kind = i.kind AND p.tbl = e.tbl AND p.timeframe = e.timeframe
            AND p.has_data AND p.start_ms < e.stop_ms AND p.stop_ms > e.start_ms) AS peers_with_data,
        EXISTS (SELECT 1 FROM sranges b WHERE b.sid = e.sid AND b.has_data AND b.tbl LIKE 'bar\_%'
            AND b.tbl NOT LIKE 'bar\_enrich:%' AND b.stop_ms <= e.start_ms) AS data_before
    FROM empty e LEFT JOIN instrument i ON i.sid = e.sid
)
SELECT
    CASE
        WHEN list_ms > 0 AND stop_ms <= list_ms THEN 'genuine: before listing'
        WHEN delist_ms > 0 AND start_ms >= delist_ms THEN 'genuine: after delisting'
        WHEN own_overlap_ms >= :min_ms THEN 'false: the instrument has bars there'
        WHEN peers_with_data > 0 AND (data_before OR (list_ms > 0 AND start_ms >= list_ms)) THEN 'suspect: listed, peers have bars'
        WHEN peers_with_data > 0 THEN 'unknown: listing time not established'
        ELSE 'unknown: nothing has bars there (outage, or never fetched)'
    END AS verdict,
    sid, scope, kind, symbol, tbl, timeframe, start_ms, stop_ms,
    to_timestamp(start_ms / 1000) AS start_at, to_timestamp(stop_ms / 1000) AS stop_at, peers_with_data
FROM evidence
ORDER BY verdict, sid, tbl, timeframe, start_ms;
ROLLBACK;
