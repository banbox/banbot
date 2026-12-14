package tool

import (
	"bytes"
	"context"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/cli/cmdkit"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/readmodel"
	"github.com/banbox/banbot/orm/schemas"
	"github.com/banbox/banbot/orm/storage"
	"github.com/spf13/cobra"
)

// InstrumentNamesSchemaVersion is the version of the JSON shape of `tool instrument-names import`.
const InstrumentNamesSchemaVersion = 1

// NameRecord is one display name of an input file: the instrument is named by (scope, symbol) or by sid.
type NameRecord struct {
	Scope  string `json:"scope,omitempty"`
	Symbol string `json:"symbol,omitempty"`
	Sid    int32  `json:"sid,omitempty"`
	Lang   string `json:"lang"`
	Name   string `json:"name"`
}

// Problem codes of an import record.
const (
	NameProblemUnknown     = "unknown_instrument"  // no live instrument has this (scope, symbol) or sid
	NameProblemAmbiguous   = "ambiguous_symbol"    // a symbol without scope exists in several scopes
	NameProblemInvalid     = "invalid_record"      // no instrument, no language or an empty name
	NameProblemConflicting = "conflicting_records" // one (instrument, language) with different names
)

// NameProblem is one rejected record; Index counts the records of the file from 1. It never carries the name.
type NameProblem struct {
	Index  int    `json:"index"`
	Code   string `json:"code"`
	Scope  string `json:"scope,omitempty"`
	Symbol string `json:"symbol,omitempty"`
	Sid    int32  `json:"sid,omitempty"`
	Lang   string `json:"lang,omitempty"`
}

// InstrumentNamesResult is the data of `tool instrument-names import --json`. Written is the number of
// instrument_name rows written, or that would be written with --dry-run; Unchanged those already holding the name.
// A file with any problem writes nothing (Applied false) and exits 1.
type InstrumentNamesResult struct {
	SchemaVersion int           `json:"schema_version"`
	Backend       string        `json:"backend"`
	Source        string        `json:"source"`
	DryRun        bool          `json:"dry_run"`
	Applied       bool          `json:"applied"`
	Records       int           `json:"records"`
	Written       int           `json:"written"`
	Unchanged     int           `json:"unchanged"`
	Problems      []NameProblem `json:"problems"`
}

// NewInstrumentNames is `tool instrument-names`: maintenance of the user-supplied instrument display names.
func NewInstrumentNames() *cobra.Command {
	cmd := &cobra.Command{Use: "instrument-names", Short: "maintain user-supplied instrument display names"}
	cmd.AddCommand(newInstrumentNamesImport())
	return cmd
}

func newInstrumentNamesImport() *cobra.Command {
	var source cmdkit.ConfigSourceFlags
	var file, format string
	var dryRun bool
	cmd := &cobra.Command{Use: "import", Short: "import display names (source=user) from a CSV or JSON file; idempotent, all-or-nothing", Args: cobra.NoArgs}
	source.Bind(cmd.Flags())
	cmd.Flags().StringVar(&file, "file", "", "CSV (header scope,symbol,lang,name or sid,lang,name) or JSON ([{scope,symbol|sid,lang,name}] or {items:[...]}); - reads stdin")
	cmd.Flags().StringVar(&format, "format", "auto", "auto (by extension, else by content), csv or json")
	cmd.Flags().BoolVar(&dryRun, "dry-run", false, "check and count the rows that would be written; write nothing")
	cmdkit.AddJSONQuery(cmd, func(cmd *cobra.Command, _ []string) (any, error) {
		if file == "" || !slices.Contains([]string{"auto", "csv", "json"}, format) {
			return nil, cmdkit.Fail("invalid_arguments", "Specify --file and a --format of auto, csv or json.")
		}
		records, err := readNameRecords(cmd.InOrStdin(), file, format)
		if err != nil {
			return nil, err
		}
		dbCfg, dataDir, err := cmdkit.LoadDatabaseConfig(&source)
		if err != nil {
			return nil, err
		}
		ctx, cancel := context.WithTimeout(cmd.Context(), 10*time.Minute)
		defer cancel()
		var opts []storage.StorageOption
		if dryRun {
			opts = append(opts, storage.ReadOnly())
		}
		st, openErr := storage.OpenStorage(ctx, dbCfg, dataDir, opts...)
		if openErr != nil {
			return nil, cmdkit.Fail("database_unavailable", "Could not connect to the configured database.")
		}
		defer st.Close()
		if !dryRun {
			if err := ensureNamesSchema(ctx, st, dbCfg); err != nil {
				return nil, err
			}
		}
		q, conn, connErr := st.Conn(ctx)
		if connErr != nil {
			return nil, cmdkit.Fail("database_unavailable", "Could not connect to the configured database.")
		}
		defer conn.Release()
		backend := readmodel.BackendTimescale
		if st.Kind() == storage.BackendQuest {
			backend = readmodel.BackendQuestDB
		}
		result, err := importInstrumentNames(ctx, catalog.On(q), records, dryRun, backend, btime.UTCStamp())
		if err != nil {
			return nil, err
		}
		if len(result.Problems) > 0 {
			return result, cmdkit.QueryExit{Code: 1}
		}
		return result, nil
	})
	return cmd
}

// ensureNamesSchema runs the schema setup every writing command runs (Storage.EnsureSchema under the configuration's
// own auto_create and migrate settings), so a database that never created instrument_name gets it before the
// write. It creates what is missing and never drops or rewrites anything; with auto_create off, or a pending
// destructive step the configuration does not allow, it refuses with a pointer to `tool db-migrate`.
func ensureNamesSchema(ctx context.Context, st *storage.Storage, dbCfg *config.DatabaseConfig) error {
	err := st.EnsureSchema(ctx, dbCfg, schemas.RefSteps())
	if err == nil {
		return nil
	}
	switch storage.KindOf(err) {
	case orm.ErrMigrationRequired:
		return cmdkit.Fail("migration_required", "The database schema needs setup before names can be written; run tool db-migrate --plan, then --apply.")
	case orm.ErrReadOnly:
		return cmdkit.Fail("read_only", "The storage is read-only.")
	}
	return cmdkit.Fail("migration_failed", "The database schema setup stopped; check the log and run tool db-migrate --plan.")
}

// namesWriteFailure is the error of a write that stopped: the rows already written stay (TimescaleDB writes in one
// transaction, so nothing; QuestDB has no multi-statement transaction, so the statements before the failing one),
// and a repeated import writes only what is missing.
func namesWriteFailure(err error, written int) error {
	msg := "The names could not be written completely; nothing is rolled back on QuestDB. Run the import again: it writes only what is missing."
	switch storage.KindOf(err) {
	case orm.ErrSchema:
		return cmdkit.Fail("migration_required", "The instrument_name table does not exist; enable database.auto_create or run tool db-migrate --apply.")
	case orm.ErrNotVisible:
		msg = "The names were written but could not be read back in time. Run the import again to confirm: it writes only what is missing."
	}
	if written == 0 {
		return cmdkit.Fail("write_failed", msg)
	}
	return cmdkit.FailWith("write_failed", msg, map[string]any{"written": written})
}

// importInstrumentNames resolves the records against the live instruments, drops what the database already holds
// and, unless dryRun, writes the rest under source user. Any problem rejects the whole file before anything is
// written; the write is the catalog's own versioned write (on QuestDB it waits for the rows to be visible), and a
// repeated import writes nothing.
func importInstrumentNames(ctx context.Context, q catalog.Store, records []NameRecord, dryRun bool, backend string, nowMS int64) (*InstrumentNamesResult, error) {
	res := &InstrumentNamesResult{SchemaVersion: InstrumentNamesSchemaVersion, Backend: backend, Source: catalog.NameSourceUser,
		DryRun: dryRun, Records: len(records), Problems: []NameProblem{}}
	instruments, err := q.ListInstruments(ctx, "")
	if err != nil {
		return nil, cmdkit.Fail("database_read_failed", "Could not read the instruments.")
	}
	type key struct{ scope, symbol string }
	byKey := make(map[key]int32, len(instruments))
	bySymbol := make(map[string][]int32)
	live := make(map[int32]bool, len(instruments))
	for _, ins := range instruments {
		byKey[key{ins.Scope, ins.Symbol}] = ins.ID
		bySymbol[ins.Symbol] = append(bySymbol[ins.Symbol], ins.ID)
		live[ins.ID] = true
	}
	type nameKey struct {
		sid  int32
		lang string
	}
	want := make(map[nameKey]string, len(records))
	first := make(map[nameKey]int, len(records))
	for i, rec := range records {
		problem := func(code string) {
			res.Problems = append(res.Problems, NameProblem{Index: i + 1, Code: code, Scope: rec.Scope, Symbol: rec.Symbol, Sid: rec.Sid, Lang: rec.Lang})
		}
		rec.Lang, rec.Name = strings.TrimSpace(rec.Lang), strings.TrimSpace(rec.Name)
		if rec.Lang == "" || len(rec.Lang) > 16 || rec.Name == "" || rec.Sid == 0 && rec.Symbol == "" || rec.Sid < 0 {
			problem(NameProblemInvalid)
			continue
		}
		sid := rec.Sid
		switch {
		case sid > 0:
			if !live[sid] {
				problem(NameProblemUnknown)
				continue
			}
		case rec.Scope != "":
			if sid = byKey[key{rec.Scope, rec.Symbol}]; sid == 0 {
				problem(NameProblemUnknown)
				continue
			}
		default:
			switch ids := bySymbol[rec.Symbol]; len(ids) {
			case 0:
				problem(NameProblemUnknown)
				continue
			case 1:
				sid = ids[0]
			default:
				problem(NameProblemAmbiguous)
				continue
			}
		}
		k := nameKey{sid, rec.Lang}
		if old, ok := want[k]; ok && old != rec.Name {
			problem(NameProblemConflicting)
			continue
		}
		want[k], first[k] = rec.Name, i+1
	}
	if len(res.Problems) > 0 {
		return res, nil
	}
	sids := make([]int32, 0, len(want))
	for k := range want {
		if !slices.Contains(sids, k.sid) {
			sids = append(sids, k.sid)
		}
	}
	slices.Sort(sids)
	stored, listErr := q.ListInstrumentNames(ctx, sids, catalog.NameSourceUser)
	if listErr != nil {
		return nil, cmdkit.Fail("database_read_failed", "Could not read the stored names.")
	}
	have := make(map[nameKey]string, len(stored))
	for _, n := range stored {
		have[nameKey{n.Sid, n.Lang}] = n.Name
	}
	var items []catalog.InstrumentName
	for k, name := range want {
		if have[k] == name {
			res.Unchanged++
			continue
		}
		items = append(items, catalog.InstrumentName{Sid: k.sid, Lang: k.lang, Name: name})
	}
	slices.SortFunc(items, func(a, b catalog.InstrumentName) int {
		if a.Sid != b.Sid {
			return int(a.Sid - b.Sid)
		}
		return strings.Compare(a.Lang, b.Lang)
	})
	if dryRun {
		res.Written = len(items)
		return res, nil
	}
	n, saveErr := q.SaveInstrumentNames(ctx, catalog.NameSourceUser, items, nowMS)
	res.Written = n
	if saveErr != nil {
		return nil, namesWriteFailure(saveErr, n)
	}
	res.Applied = true
	return res, nil
}

// readNameRecords reads the input file: JSON (a list, {items}, or a whole `--json` envelope) or CSV with a header.
func readNameRecords(stdin io.Reader, path, format string) ([]NameRecord, error) {
	var raw []byte
	var err error
	if path == "-" {
		raw, err = io.ReadAll(io.LimitReader(stdin, 64<<20))
	} else {
		raw, err = os.ReadFile(path)
	}
	if err != nil {
		return nil, cmdkit.Fail("invalid_arguments", "Could not read the names file.")
	}
	raw = bytes.TrimPrefix(raw, []byte("\xef\xbb\xbf"))
	if format == "auto" {
		format = "csv"
		trimmed := bytes.TrimSpace(raw)
		if strings.HasSuffix(strings.ToLower(path), ".json") || len(trimmed) > 0 && (trimmed[0] == '[' || trimmed[0] == '{') {
			format = "json"
		}
	}
	var records []NameRecord
	if format == "json" {
		records, err = parseNameJSON(raw)
	} else {
		records, err = parseNameCSV(raw)
	}
	if err != nil {
		return nil, err
	}
	if len(records) == 0 {
		return nil, cmdkit.Fail("invalid_arguments", "The names file lists no records.")
	}
	return records, nil
}

func parseNameJSON(raw []byte) ([]NameRecord, error) {
	bad := cmdkit.Fail("invalid_arguments", "The names file is not a JSON list of records.")
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) > 0 && trimmed[0] == '[' {
		var list []NameRecord
		if err := json.Unmarshal(trimmed, &list); err != nil {
			return nil, bad
		}
		return list, nil
	}
	var doc struct {
		Items []NameRecord `json:"items"`
		Data  *struct {
			Items []NameRecord `json:"items"`
		} `json:"data"`
	}
	if err := json.Unmarshal(trimmed, &doc); err != nil {
		return nil, bad
	}
	if doc.Data != nil {
		return doc.Data.Items, nil
	}
	return doc.Items, nil
}

func parseNameCSV(raw []byte) ([]NameRecord, error) {
	r := csv.NewReader(bytes.NewReader(raw))
	r.FieldsPerRecord = -1
	r.TrimLeadingSpace = true
	rows, err := r.ReadAll()
	if err != nil || len(rows) == 0 {
		return nil, cmdkit.Fail("invalid_arguments", "The names file is not valid CSV with a header row.")
	}
	col := map[string]int{}
	for i, name := range rows[0] {
		col[strings.ToLower(strings.TrimSpace(name))] = i
	}
	_, hasSid := col["sid"]
	_, hasSymbol := col["symbol"]
	_, hasLang := col["lang"]
	_, hasName := col["name"]
	if !hasLang || !hasName || !hasSid && !hasSymbol {
		return nil, cmdkit.Fail("invalid_arguments", "The CSV header must name the columns scope, symbol (or sid), lang and name.")
	}
	field := func(row []string, name string) string {
		if i, ok := col[name]; ok && i < len(row) {
			return strings.TrimSpace(row[i])
		}
		return ""
	}
	var out []NameRecord
	for n, row := range rows[1:] {
		if len(row) == 1 && strings.TrimSpace(row[0]) == "" {
			continue
		}
		rec := NameRecord{Scope: field(row, "scope"), Symbol: field(row, "symbol"), Lang: field(row, "lang"), Name: field(row, "name")}
		if s := field(row, "sid"); s != "" {
			if _, err := fmt.Sscanf(s, "%d", &rec.Sid); err != nil {
				return nil, cmdkit.Fail("invalid_arguments", fmt.Sprintf("Row %d: sid is not a number.", n+2))
			}
		}
		out = append(out, rec)
	}
	return out, nil
}
