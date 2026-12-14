package tool

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/banbox/banbot/cli/cmdkit"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/readmodel/readmodeltest"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/orm/storage/storagetest"
	"github.com/jackc/pgx/v5"
)

// namesImportEnv is one database an import test runs against, with the config file of the command.
type namesImportEnv struct {
	st      *storage.Storage
	dataDir string
	cfgPath string
	seed    *readmodeltest.Seeded
	dbType  string
}

func (e *namesImportEnv) run(t *testing.T, file string, extra ...string) (InstrumentNamesResult, envelope) {
	t.Helper()
	args := append([]string{"import", "--json", "--no-default", "--config", e.cfgPath, "--datadir", e.dataDir, "--file", file}, extra...)
	env := runJSON(t, NewInstrumentNames(), args)
	var res InstrumentNamesResult
	if len(env.Data) > 0 {
		if err := json.Unmarshal(env.Data, &res); err != nil {
			t.Fatal(err)
		}
	}
	return res, env
}

func (e *namesImportEnv) userNames(t *testing.T, ctx context.Context) map[string]string {
	t.Helper()
	q, conn, err := e.st.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()
	var got map[string]string
	waitFor(t, func() error {
		names, err := catalog.On(q).ListInstrumentNames(ctx, nil, catalog.NameSourceUser)
		if err != nil {
			return err
		}
		got = map[string]string{}
		for _, n := range names {
			got[fmt.Sprintf("%d/%s", n.Sid, n.Lang)] = n.Name
		}
		return nil
	})
	return got
}

// scratchPgURL creates a database of its own on the TimescaleDB server, so a test can drop tables and add triggers.
func scratchPgURL(t *testing.T) string {
	t.Helper()
	_, _ = ormtest.RealDBConfig(t, ormtest.RealDBPgEnv, "timescale") // skips without integration env
	dsn := os.Getenv(ormtest.RealDBPgEnv)
	ctx := t.Context()
	admin, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	name := "banbot_names_" + strconv.FormatInt(time.Now().UnixNano(), 36)
	t.Cleanup(func() {
		_, _ = admin.Exec(context.Background(), "DROP DATABASE IF EXISTS "+pgx.Identifier{name}.Sanitize()+" WITH (FORCE)")
		_ = admin.Close(context.Background())
	})
	if _, err := admin.Exec(ctx, "CREATE DATABASE "+pgx.Identifier{name}.Sanitize()); err != nil {
		t.Fatal(err)
	}
	u, err := url.Parse(dsn)
	if err != nil {
		t.Fatal(err)
	}
	u.Path = "/" + name
	return u.String()
}

func openNamesEnv(t *testing.T, dbType, dsn string) *namesImportEnv {
	t.Helper()
	cfg, dataDir := ormtest.RealDBConfig(t, map[string]string{"timescale": ormtest.RealDBPgEnv, "questdb": ormtest.RealDBQuestEnv}[dbType], dbType)
	cfg.Url = dsn
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	st, err := storage.OpenStorage(ctx, cfg, dataDir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(st.Close)
	if err := st.EnsureSchema(ctx, cfg, storagetest.KitRefSteps); err != nil {
		t.Fatal(err)
	}
	seed := readmodeltest.Seed(ctx, t, st, dataDir)
	cfgPath := filepath.Join(t.TempDir(), "config.yml")
	yml := fmt.Sprintf("database:\n  url: %q\n  db_type: %s\n  auto_create: true\n", dsn, dbType)
	if err := os.WriteFile(cfgPath, []byte(yml), 0o600); err != nil {
		t.Fatal(err)
	}
	return &namesImportEnv{st: st, dataDir: dataDir, cfgPath: cfgPath, seed: seed, dbType: dbType}
}

func writeNamesFile(t *testing.T, body string) string {
	t.Helper()
	file := filepath.Join(t.TempDir(), "names.csv")
	if err := os.WriteFile(file, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return file
}

// The first non-dry-run import into a database whose instrument_name table was never created sets the schema up
// itself (EnsureSchema), instead of failing on the missing table.
func TestRealDBTimescaleInstrumentNamesImportCreatesMissingTable(t *testing.T) {
	env := openNamesEnv(t, "timescale", scratchPgURL(t))
	ctx := t.Context()
	if _, err := env.st.Pool().Exec(ctx, "DROP TABLE instrument_name"); err != nil {
		t.Fatal(err)
	}
	stock := env.seed.Sids["600519.SH"]
	file := writeNamesFile(t, fmt.Sprintf("sid,lang,name\n%d,zh,茅台\n", stock))
	if res, e := env.run(t, file, "--dry-run"); e.Error != nil || res.Written != 1 || res.Applied {
		t.Fatalf("dry run on a database without the table: %+v %+v", res, e)
	}
	res, e := env.run(t, file)
	if e.Error != nil || e.exit != "" || !res.Applied || res.Written != 1 {
		t.Fatalf("import without the table: %+v %+v", res, e)
	}
	if got := env.userNames(t, ctx); got[fmt.Sprintf("%d/zh", stock)] != "茅台" {
		t.Fatalf("names = %v", got)
	}
}

func TestRealDBQuestInstrumentNamesImportCreatesMissingTable(t *testing.T) {
	env := openNamesEnv(t, "questdb", os.Getenv(ormtest.RealDBQuestEnv))
	ctx := t.Context()
	// the table is a derived side table of the throwaway test server; the package holds the real-DB lock
	if _, err := env.st.Pool().Exec(ctx, "DROP TABLE IF EXISTS "+storage.NameTableQ); err != nil {
		t.Fatal(err)
	}
	stock := env.seed.Sids["600519.SH"]
	file := writeNamesFile(t, fmt.Sprintf("sid,lang,name\n%d,zh,茅台\n", stock))
	res, e := env.run(t, file)
	if e.Error != nil || e.exit != "" || !res.Applied || res.Written != 1 {
		t.Fatalf("import without the table: %+v %+v", res, e)
	}
	if got := env.userNames(t, ctx); got[fmt.Sprintf("%d/zh", stock)] != "茅台" {
		t.Fatalf("names = %v", got)
	}
}

// On TimescaleDB the write is one transaction: a row the database rejects leaves no earlier row of the file behind.
func TestRealDBTimescaleInstrumentNamesImportIsAtomic(t *testing.T) {
	env := openNamesEnv(t, "timescale", scratchPgURL(t))
	ctx := t.Context()
	for _, ddl := range []string{
		`CREATE FUNCTION names_reject() RETURNS trigger AS $$ BEGIN IF NEW.name = 'boom' THEN RAISE EXCEPTION 'rejected'; END IF; RETURN NEW; END $$ LANGUAGE plpgsql`,
		`CREATE TRIGGER names_reject BEFORE INSERT OR UPDATE ON instrument_name FOR EACH ROW EXECUTE FUNCTION names_reject()`,
	} {
		if _, err := env.st.Pool().Exec(ctx, ddl); err != nil {
			t.Fatal(err)
		}
	}
	a, b := env.seed.Sids["600519.SH"], int32(0)
	for _, sid := range env.seed.Sids {
		if sid != a && b == 0 {
			b = sid
		}
	}
	before := env.userNames(t, ctx) // the seed already holds a user name
	file := writeNamesFile(t, fmt.Sprintf("sid,lang,name\n%d,zh,first\n%d,zh,boom\n%d,en,third\n", a, b, a))
	res, e := env.run(t, file)
	if e.Error == nil || e.Error.Code != "write_failed" || res.Applied {
		t.Fatalf("a rejected row must fail the import: %+v %+v", res, e)
	}
	if got := env.userNames(t, ctx); fmt.Sprint(got) != fmt.Sprint(before) {
		t.Fatalf("a failed import left rows behind: before %v, after %v", before, got)
	}
	// the rejected row removed, the same file imports completely
	file = writeNamesFile(t, fmt.Sprintf("sid,lang,name\n%d,zh,first\n%d,zh,second\n%d,en,third\n", a, b, a))
	if res, e = env.run(t, file); e.Error != nil || !res.Applied || res.Written != 3 {
		t.Fatalf("retry: %+v %+v", res, e)
	}
}

// QuestDB has no multi-statement transaction, so the write is not atomic across statements; it is resumable: rows an
// earlier (interrupted) run wrote are recognised and only the missing ones are written.
func TestRealDBQuestInstrumentNamesImportResumes(t *testing.T) {
	env := openNamesEnv(t, "questdb", os.Getenv(ormtest.RealDBQuestEnv))
	ctx := t.Context()
	a, b := env.seed.Sids["600519.SH"], int32(0)
	for _, sid := range env.seed.Sids {
		if sid != a && b == 0 {
			b = sid
		}
	}
	// an earlier run got as far as the first name
	q, conn, err := env.st.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, werr := catalog.On(q).SaveInstrumentNames(ctx, catalog.NameSourceUser, []catalog.InstrumentName{{Sid: a, Lang: "zh", Name: "first"}}, time.Now().UnixMilli()); werr != nil {
		t.Fatal(werr)
	}
	conn.Release()
	file := writeNamesFile(t, fmt.Sprintf("sid,lang,name\n%d,zh,first\n%d,zh,second\n%d,en,third\n", a, b, a))
	res, e := env.run(t, file)
	if e.Error != nil || !res.Applied || res.Written != 2 || res.Unchanged != 1 {
		t.Fatalf("resume: %+v %+v", res, e)
	}
	want := map[string]string{fmt.Sprintf("%d/zh", a): "first", fmt.Sprintf("%d/zh", b): "second", fmt.Sprintf("%d/en", a): "third"}
	waitFor(t, func() error {
		got := env.userNames(t, ctx)
		for k, v := range want {
			if got[k] != v {
				return fmt.Errorf("names = %v, want %v", got, want)
			}
		}
		return nil
	})
}

// namesWriteFailure tells the operator what state a failed write leaves and what to do.
func TestNamesWriteFailureMessages(t *testing.T) {
	for _, tc := range []struct {
		name    string
		err     error
		written int
		code    string
		details bool
	}{
		{"exec failed", storage.NewDbErr(core.ErrDbExecFail, fmt.Errorf("boom")), 0, "write_failed", false},
		{"not visible", orm.NotVisibleErr("late"), 3, "write_failed", true},
		{"missing table", orm.DBErrorf(orm.ErrSchema, core.ErrDbExecFail, "no table"), 0, "migration_required", false},
	} {
		var qe *cmdkit.QueryError
		err := namesWriteFailure(tc.err, tc.written)
		if !errors.As(err, &qe) || qe.Code != tc.code || (qe.Details != nil) != tc.details || qe.Message == "" {
			t.Errorf("%s: %+v", tc.name, err)
		}
	}
}
