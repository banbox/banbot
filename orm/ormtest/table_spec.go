package ormtest

import (
	"regexp"
	"strings"
	"testing"
)

// The membership DDL is pinned byte for byte to the hand-written statements the spec replaced.
const (
	GoldenMembershipQuest = `CREATE TABLE IF NOT EXISTS membership_q (
  ts         TIMESTAMP,
  grp        SYMBOL CAPACITY 4096,
  sid        INT,
  start_ms   LONG,
  end_ms     LONG,
  weight     DOUBLE,
  is_deleted BOOLEAN
) TIMESTAMP(ts) PARTITION BY YEAR WAL
DEDUP UPSERT KEYS(grp, sid, start_ms, ts)`
	GoldenMembershipSyncQuest = `CREATE TABLE IF NOT EXISTS membership_sync_q (
  ts          TIMESTAMP,
  grp         SYMBOL CAPACITY 4096,
  source      SYMBOL,
  through_ms  LONG,
  snapshot_ms LONG,
  updated_ms  LONG,
  is_deleted  BOOLEAN
) TIMESTAMP(ts) PARTITION BY YEAR WAL
DEDUP UPSERT KEYS(grp, source, ts)`
	GoldenMembershipPg = `CREATE TABLE IF NOT EXISTS public.membership (
    grp      text   NOT NULL,
    sid      int4   NOT NULL,
    start_ms int8   NOT NULL,
    end_ms   int8   NOT NULL DEFAULT 0,
    weight   float8 NOT NULL DEFAULT 0,
    PRIMARY KEY (grp, sid, start_ms)
)`
	GoldenMembershipPgIndex = `CREATE INDEX IF NOT EXISTS membership_sid_idx ON public.membership (sid)`
	GoldenMembershipSyncPg  = `CREATE TABLE IF NOT EXISTS public.membership_sync (
    grp         text NOT NULL,
    source      text NOT NULL,
    through_ms  int8 NOT NULL DEFAULT 0,
    snapshot_ms int8 NOT NULL DEFAULT 0,
    updated_ms  int8 NOT NULL DEFAULT 0,
    PRIMARY KEY (grp, source)
)`
)

var ddlSpace = regexp.MustCompile(`\s+`)

// normalizeDDL makes two statements comparable: whitespace, case of keywords and the spacing around parentheses
// and commas do not matter.
func NormalizeDDL(s string) string {
	s = ddlSpace.ReplaceAllString(strings.TrimSpace(s), " ")
	s = strings.NewReplacer(" (", "(", "( ", "(", " )", ")", ", ", ",", " ,", ",").Replace(s)
	return strings.ToLower(strings.TrimSuffix(s, ";"))
}

// migrationStatement extracts the CREATE TABLE statement of table from a migration script.
func MigrationStatement(t *testing.T, script, table string) string {
	t.Helper()
	re := regexp.MustCompile(`(?s)CREATE TABLE IF NOT EXISTS (?:public\.)?` + regexp.QuoteMeta(table) + `\s*\(.*?;`)
	m := re.FindString(script)
	if m == "" {
		t.Fatalf("migration script has no CREATE TABLE for %s", table)
	}
	return m
}
