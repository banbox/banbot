package storage

import (
	"context"
	"fmt"
	"regexp"
	"strconv"
	"strings"

	"github.com/banbox/banbot/orm"
	"github.com/jackc/pgx/v5"
)

// Migration steps. A migration script is parsed once into versions, and a version into units: one unit per SQL
// statement plus one unit for the Go hook of the version. The runners of both backends execute exactly these
// units in order (migrationUnit.applyPg and Storage.applyQuestDBMigrations) and the plan (PlanMigrations)
// describes exactly these units (migrationUnit.Describe), so what the plan lists is what a run executes.

// StepKind is the class of a migration step.
type StepKind string

const (
	StepCreate   StepKind = "create"
	StepAlter    StepKind = "alter"
	StepRename   StepKind = "rename"
	StepDrop     StepKind = "drop"
	StepDelete   StepKind = "delete"
	StepTruncate StepKind = "truncate"
	StepInsert   StepKind = "insert"
	StepUpdate   StepKind = "update"
	StepOther    StepKind = "other"
)

// migrationUnit is one statement (SQL) or the hook (Hook) of a migration version.
type migrationUnit struct {
	Version int64
	Seq     int // 1-based position inside the version
	SQL     string
	Hook    string // hook name, set instead of SQL
}

// migrationVersion is one numbered section of a migration script.
type migrationVersion struct {
	Version int64
	Units   []migrationUnit
	err     error
}

// klineToBarHook names the hook that turns the former kline_<tf> tables into the default bar family's tables.
const klineToBarHook = "kline-to-bar-tables"

// pgMigrationVersions parses the PostgreSQL migration script into versions of units.
func pgMigrationVersions(ddl string) []migrationVersion {
	var out []migrationVersion
	for _, m := range parsePgMigrations(ddl) {
		if m.err != nil {
			out = append(out, migrationVersion{err: m.err})
			continue
		}
		v := migrationVersion{Version: m.version}
		for _, stmt := range splitPgStatements(m.sql) {
			v.Units = append(v.Units, migrationUnit{Version: m.version, Seq: len(v.Units) + 1, SQL: stmt})
		}
		if pgMigrationHooks[m.version] != nil {
			v.Units = append(v.Units, migrationUnit{Version: m.version, Seq: len(v.Units) + 1, Hook: klineToBarHook})
		}
		out = append(out, v)
	}
	return out
}

// questMigrationVersions parses the QuestDB migration script into versions of units. A section whose marker is
// not a number is skipped.
func questMigrationVersions(ddl string) []migrationVersion {
	var out []migrationVersion
	for _, section := range strings.Split(ddl, "-- version") {
		lines := strings.SplitN(strings.TrimSpace(section), "\n", 2)
		if len(lines) != 2 {
			continue
		}
		version, err := strconv.ParseInt(strings.TrimSpace(lines[0]), 10, 64)
		if err != nil {
			continue
		}
		v := migrationVersion{Version: version}
		for _, stmt := range SplitQuestDBStatements(lines[1]) {
			v.Units = append(v.Units, migrationUnit{Version: version, Seq: len(v.Units) + 1, SQL: stmt})
		}
		if questMigrationHooks[version] != nil {
			v.Units = append(v.Units, migrationUnit{Version: version, Seq: len(v.Units) + 1, Hook: klineToBarHook})
		}
		out = append(out, v)
	}
	return out
}

// applyPg runs the unit inside the migration transaction.
func (u migrationUnit) applyPg(ctx context.Context, tx pgx.Tx) error {
	if u.Hook != "" {
		hook := pgMigrationHooks[u.Version]
		if hook == nil {
			return fmt.Errorf("pg migration %d: hook %s is not registered", u.Version, u.Hook)
		}
		if err := hook(ctx, tx); err != nil {
			return fmt.Errorf("pg migration %d: %w", u.Version, err)
		}
		return nil
	}
	return execMultiSQLTx(ctx, tx, u.SQL)
}

// legacyBarPair is one former kline_<tf> table and the bar-family table that replaces it.
type legacyBarPair struct{ Source, Target, TF string }

// legacyBarPairs are the table renames of the kline-to-bar hook, shared by both backends' hooks and the plan.
func legacyBarPairs() []legacyBarPair {
	fam := orm.BarFamilyFor("", "")
	var out []legacyBarPair
	for _, tf := range orm.StoredKlineTimeframes() {
		out = append(out, legacyBarPair{Source: legacyBarTable(tf), Target: fam.Table(tf), TF: tf})
	}
	return out
}

// splitPgStatements splits a PostgreSQL script into statements without comments. It honours single-quoted
// strings, dollar-quoted bodies ($$ ... $$, $tag$ ... $tag$), -- and /* */ comments.
func splitPgStatements(script string) []string {
	var out []string
	var cur strings.Builder
	flush := func() {
		if text := strings.TrimSpace(cur.String()); text != "" {
			out = append(out, text)
		}
		cur.Reset()
	}
	for i := 0; i < len(script); {
		c := script[i]
		switch {
		case c == '-' && strings.HasPrefix(script[i:], "--"):
			j := strings.IndexByte(script[i:], '\n')
			if j < 0 {
				i = len(script)
			} else {
				i += j
			}
		case c == '/' && strings.HasPrefix(script[i:], "/*"):
			j := strings.Index(script[i+2:], "*/")
			if j < 0 {
				i = len(script)
			} else {
				i += j + 4
			}
		case c == '\'':
			j := i + 1
			for j < len(script) {
				if script[j] == '\'' {
					if j+1 < len(script) && script[j+1] == '\'' {
						j += 2
						continue
					}
					break
				}
				j++
			}
			end := min(j+1, len(script))
			cur.WriteString(script[i:end])
			i = end
		case c == '$':
			tag := dollarTagRe.FindString(script[i:])
			if tag == "" {
				cur.WriteByte(c)
				i++
				break
			}
			j := strings.Index(script[i+len(tag):], tag)
			end := len(script)
			if j >= 0 {
				end = i + len(tag) + j + len(tag)
			}
			cur.WriteString(script[i:end])
			i = end
		case c == ';':
			flush()
			i++
		default:
			cur.WriteByte(c)
			i++
		}
	}
	flush()
	return out
}

var dollarTagRe = regexp.MustCompile(`^\$[A-Za-z_][A-Za-z0-9_]*\$|^\$\$`)

// StepInfo is the static description of one unit: what it does and to which tables, before any database is
// asked.
type StepInfo struct {
	Kind        StepKind
	Tables      []string
	Destructive bool // removes rows or tables, or renames data so that the previous version cannot read it
	Description string
}

var (
	reCreate   = regexp.MustCompile(`(?is)^create\s+(?:unique\s+)?(table|index|sequence|extension|materialized\s+view|view)\s+(?:if\s+not\s+exists\s+)?(\S+)(?:.*?\bon\s+(?:only\s+)?(\S+))?`)
	reAlter    = regexp.MustCompile(`(?is)^alter\s+(table|index|sequence)\s+(?:if\s+exists\s+)?(\S+)\s+(.*)$`)
	reDrop     = regexp.MustCompile(`(?is)^drop\s+(table|index|sequence|view|materialized\s+view)\s+(?:if\s+exists\s+)?(\S+)`)
	reDelete   = regexp.MustCompile(`(?is)^delete\s+from\s+(?:only\s+)?(\S+)`)
	reTruncate = regexp.MustCompile(`(?is)^truncate\s+(?:table\s+)?(?:only\s+)?(\S+)`)
	reInsert   = regexp.MustCompile(`(?is)^insert\s+into\s+(\S+)`)
	reUpdate   = regexp.MustCompile(`(?is)^update\s+(?:only\s+)?(\S+)`)
	reRenameTo = regexp.MustCompile(`(?is)^rename\s+to\b`)
	reDoAlter  = regexp.MustCompile(`(?is)alter\s+table\s+(?:if\s+exists\s+)?([^\s;]+)\s+rename\s+column`)
	reQuoted   = regexp.MustCompile(`'((?:kline|bar)_[A-Za-z0-9_]+)'`)
)

// tableName strips the schema, quotes and any column list from a table token.
func tableName(tok string) string {
	tok = strings.TrimRight(tok, ",;")
	if i := strings.IndexByte(tok, '('); i >= 0 {
		tok = tok[:i]
	}
	if i := strings.LastIndexByte(tok, '.'); i >= 0 {
		tok = tok[i+1:]
	}
	return strings.Trim(tok, `"'`)
}

// Describe classifies the unit. It only reads the statement text, so the plan and the destructive-step gate
// derive from the very statements the runners execute.
func (u migrationUnit) Describe() StepInfo {
	if u.Hook != "" {
		return StepInfo{Kind: StepRename, Destructive: true,
			Description: "rename the former kline_<tf> tables to the default bar family tables and rewrite sranges"}
	}
	sql := strings.TrimSpace(u.SQL)
	switch {
	case hasWord(sql, "do"):
		return describeDo(sql)
	}
	if m := reCreate.FindStringSubmatch(sql); m != nil {
		table := tableName(m[2])
		if strings.HasPrefix(strings.ToLower(m[1]), "index") && m[3] != "" {
			table = tableName(m[3])
		}
		return StepInfo{Kind: StepCreate, Tables: []string{table}, Description: fmt.Sprintf("create %s %s if missing", strings.ToLower(m[1]), tableName(m[2]))}
	}
	if m := reAlter.FindStringSubmatch(sql); m != nil {
		return describeAlter(strings.ToLower(m[1]), tableName(m[2]), strings.TrimSpace(m[3]))
	}
	if m := reDrop.FindStringSubmatch(sql); m != nil {
		kind := strings.ToLower(m[1])
		name := tableName(m[2])
		if kind == "table" || strings.HasSuffix(kind, "view") {
			return StepInfo{Kind: StepDrop, Tables: []string{name}, Destructive: true, Description: "drop " + kind + " " + name}
		}
		return StepInfo{Kind: StepDrop, Description: "drop " + kind + " " + name}
	}
	if m := reDelete.FindStringSubmatch(sql); m != nil {
		name := tableName(m[1])
		return StepInfo{Kind: StepDelete, Tables: []string{name}, Destructive: true, Description: "delete rows of " + name}
	}
	if m := reTruncate.FindStringSubmatch(sql); m != nil {
		name := tableName(m[1])
		return StepInfo{Kind: StepTruncate, Tables: []string{name}, Destructive: true, Description: "remove all rows of " + name}
	}
	if m := reInsert.FindStringSubmatch(sql); m != nil {
		name := tableName(m[1])
		return StepInfo{Kind: StepInsert, Tables: []string{name}, Description: "insert rows into " + name}
	}
	if m := reUpdate.FindStringSubmatch(sql); m != nil {
		name := tableName(m[1])
		return StepInfo{Kind: StepUpdate, Tables: []string{name}, Description: "update rows of " + name}
	}
	return StepInfo{Kind: StepOther, Description: firstLine(sql)}
}

func hasWord(sql, word string) bool {
	if len(sql) < len(word) || !strings.EqualFold(sql[:len(word)], word) {
		return false
	}
	return len(sql) == len(word) || sql[len(word)] == ' ' || sql[len(word)] == '\n' || sql[len(word)] == '\t' || sql[len(word)] == '$'
}

func firstLine(sql string) string {
	line, _, _ := strings.Cut(sql, "\n")
	if len(line) > 80 {
		line = line[:80]
	}
	return line
}

func describeAlter(object, name, rest string) StepInfo {
	lower := strings.ToLower(rest)
	switch {
	case reRenameTo.MatchString(rest), strings.HasPrefix(lower, "rename "):
		kind := "rename"
		if strings.HasPrefix(lower, "rename column") {
			kind = "rename column of"
		}
		if object == "table" {
			return StepInfo{Kind: StepRename, Tables: []string{name}, Destructive: true, Description: kind + " table " + name}
		}
		return StepInfo{Kind: StepRename, Description: "rename " + object + " " + name}
	case strings.HasPrefix(lower, "drop column"):
		return StepInfo{Kind: StepDrop, Tables: []string{name}, Destructive: true, Description: "drop a column of " + name}
	}
	return StepInfo{Kind: StepAlter, Tables: tablesOf(object, name), Description: "alter " + object + " " + name}
}

func tablesOf(object, name string) []string {
	if object == "table" {
		return []string{name}
	}
	return nil
}

// describeDo classifies a DO $$ ... $$ block by the statements inside it. Column renames inside a block run
// only on databases that still have the legacy column, so they are listed as renames of the named tables.
func describeDo(sql string) StepInfo {
	if m := reDoAlter.FindStringSubmatch(sql); m != nil {
		name := tableName(m[1])
		tables := []string{name}
		if strings.Contains(name, "%") { // dynamic: the quoted table list of the block
			tables = nil
			for _, q := range reQuoted.FindAllStringSubmatch(sql, -1) {
				tables = append(tables, q[1])
			}
		}
		return StepInfo{Kind: StepRename, Tables: tables, Destructive: true, Description: "rename a legacy column of " + strings.Join(tables, ", ")}
	}
	lower := strings.ToLower(sql)
	if strings.Contains(lower, "delete from") || strings.Contains(lower, "drop table") {
		return StepInfo{Kind: StepDelete, Destructive: true, Description: "conditional delete block"}
	}
	return StepInfo{Kind: StepAlter, Description: "conditional schema block"}
}
