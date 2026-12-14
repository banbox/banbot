package tool

import (
	"encoding/json"
	"fmt"
	"github.com/banbox/banbot/cli/cmdkit"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/readmodel"
	"github.com/banbox/banbot/orm/readmodel/readmodeltest"
	"github.com/banbox/banbot/orm/storage/storagetest"
)

func TestInstrumentNamesInputFormats(t *testing.T) {
	dir := t.TempDir()
	write := func(name, body string) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	want := []NameRecord{{Scope: "XSHG", Symbol: "600519.SH", Lang: "zh", Name: "茅台"}, {Sid: 7, Lang: "en", Name: "Moutai"}}
	for name, body := range map[string]string{
		"a.csv":  "\xef\xbb\xbfScope, Symbol ,sid,lang,name\nXSHG,600519.SH,,zh,茅台\n\n,,7,en,Moutai\n",
		"b.json": `[{"scope":"XSHG","symbol":"600519.SH","lang":"zh","name":"茅台"},{"sid":7,"lang":"en","name":"Moutai"}]`,
		"c.json": `{"items":[{"scope":"XSHG","symbol":"600519.SH","lang":"zh","name":"茅台"},{"sid":7,"lang":"en","name":"Moutai"}]}`,
		"d.json": `{"version":1,"data":{"items":[{"scope":"XSHG","symbol":"600519.SH","lang":"zh","name":"茅台"},{"sid":7,"lang":"en","name":"Moutai"}]}}`,
		"e.dat":  `[{"scope":"XSHG","symbol":"600519.SH","lang":"zh","name":"茅台"},{"sid":7,"lang":"en","name":"Moutai"}]`,
	} {
		got, err := readNameRecords(nil, write(name, body), "auto")
		if err != nil || len(got) != 2 || got[0] != want[0] || got[1] != want[1] {
			t.Errorf("%s: %+v %v", name, got, err)
		}
	}
	for name, body := range map[string]string{
		"empty.csv":  "",
		"nolang.csv": "symbol,name\nX,y\n",
		"nosym.csv":  "lang,name\nzh,y\n",
		"badsid.csv": "sid,lang,name\nabc,zh,y\n",
		"none.json":  `[]`,
		"bad.json":   `{"items": 3}`,
	} {
		if _, err := readNameRecords(nil, write(name, body), "auto"); err == nil {
			t.Errorf("%s accepted", name)
		}
	}
}

func TestInstrumentNamesBadArguments(t *testing.T) {
	for name, args := range map[string][]string{"no file": {"import"}, "format": {"import", "--file", "x", "--format", "xml"}} {
		cmd := NewInstrumentNames()
		if e := runJSON(t, cmd, append(args, "--json", "--no-default")); e.Error == nil || e.Error.Code != "invalid_arguments" {
			t.Errorf("%s: %+v", name, e)
		}
	}
}

// The JSON shape is a contract: it changes only with InstrumentNamesSchemaVersion.
func TestInstrumentNamesResultGolden(t *testing.T) {
	res := InstrumentNamesResult{SchemaVersion: InstrumentNamesSchemaVersion, Backend: "questdb", Source: "user", DryRun: true,
		Records: 4, Written: 2, Unchanged: 1, Problems: []NameProblem{{Index: 3, Code: NameProblemUnknown, Scope: "XSHG", Symbol: "NOPE", Lang: "zh"},
			{Index: 4, Code: NameProblemInvalid, Sid: 9}}}
	empty := InstrumentNamesResult{SchemaVersion: InstrumentNamesSchemaVersion, Backend: "timescale", Source: "user", Applied: true, Records: 1, Written: 1, Problems: []NameProblem{}}
	raw, err := json.MarshalIndent(cmdkit.NormalizeEmptyCollections(map[string]any{"problems": res, "applied": empty}), "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	raw = append(raw, '\n')
	path := filepath.Join("testdata", "instrument_names.golden.json")
	if *updateGolden {
		if err := os.WriteFile(path, raw, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	want, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(want) != string(raw) {
		t.Fatalf("the instrument-names JSON shape changed; review and run go test ./cli/tool -run TestInstrumentNamesResultGolden -update\n%s", raw)
	}
}

func TestRealDBQuestInstrumentNamesImport(t *testing.T) {
	realDBInstrumentNames(t, ormtest.RealDBQuestEnv, "questdb")
}

func TestRealDBTimescaleInstrumentNamesImport(t *testing.T) {
	realDBInstrumentNames(t, ormtest.RealDBPgEnv, "timescale")
}

func realDBInstrumentNames(t *testing.T, env, dbType string) {
	st, dataDir := storagetest.RealDBOpen(t, env, dbType)
	ctx := t.Context()
	seed := readmodeltest.Seed(ctx, t, st, dataDir)
	stock := seed.Sids["600519.SH"]
	var other int32
	for _, sid := range seed.Sids {
		if sid != stock && other == 0 {
			other = sid
		}
	}
	cfgPath := filepath.Join(t.TempDir(), "config.yml")
	yml := fmt.Sprintf("database:\n  url: %q\n  db_type: %s\n", os.Getenv(env), dbType)
	if err := os.WriteFile(cfgPath, []byte(yml), 0o600); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(t.TempDir(), "names.csv")
	writeFile := func(body string) {
		if err := os.WriteFile(file, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	base := []string{"--json", "--no-default", "--config", cfgPath, "--datadir", dataDir, "--file", file}
	run := func(extra ...string) (InstrumentNamesResult, envelope) {
		t.Helper()
		e := runJSON(t, NewInstrumentNames(), append(append([]string{"import"}, base...), extra...))
		var res InstrumentNamesResult
		if len(e.Data) > 0 {
			if err := json.Unmarshal(e.Data, &res); err != nil {
				t.Fatal(err)
			}
		}
		return res, e
	}
	// 1. dry run counts the writes and writes nothing
	writeFile(fmt.Sprintf("scope,symbol,sid,lang,name\n%s,600519.SH,,zh,茅台导入\n,,%d,ja,貴州茅台\n", seed.Scope, stock))
	res, e := run("--dry-run")
	if e.Error != nil || e.exit != "" || !res.DryRun || res.Applied || res.Written != 2 || res.Unchanged != 0 || len(res.Problems) != 0 || res.Source != "user" || res.Records != 2 {
		t.Fatalf("dry run: %+v %+v", res, e)
	}
	detailNames := func() []readmodel.Name {
		t.Helper()
		var out []readmodel.Name
		waitFor(t, func() error {
			var detail struct {
				Instrument struct {
					Names []readmodel.Name `json:"names"`
				} `json:"instrument"`
			}
			cmd := NewSymbols()
			env := runJSON(t, cmd, []string{"--sid", fmt.Sprint(stock), "--json", "--no-default", "--config", cfgPath, "--datadir", dataDir})
			if env.Error != nil {
				return fmt.Errorf("%+v", env.Error)
			}
			if err := json.Unmarshal(env.Data, &detail); err != nil {
				return err
			}
			out = detail.Instrument.Names
			return nil
		})
		return out
	}
	for _, n := range detailNames() {
		if n.Lang == "ja" || n.Name == "茅台导入" {
			t.Fatalf("dry run wrote %+v", n)
		}
	}

	// 2. apply writes, a repeat writes nothing
	res, e = run()
	if e.Error != nil || e.exit != "" || !res.Applied || res.Written != 2 || res.Unchanged != 0 {
		t.Fatalf("apply: %+v %+v", res, e)
	}
	got := map[string]string{}
	waitFor(t, func() error {
		got = map[string]string{}
		for _, n := range detailNames() {
			if n.Source == "user" {
				got[n.Lang] = n.Name
			}
		}
		if got["zh"] != "茅台导入" || got["ja"] != "貴州茅台" {
			return fmt.Errorf("user names = %v", got)
		}
		return nil
	})
	res, e = run()
	if e.Error != nil || e.exit != "" || !res.Applied || res.Written != 0 || res.Unchanged != 2 {
		t.Fatalf("repeat: %+v %+v", res, e)
	}
	// the user name wins over the venue's for the same language
	for _, n := range detailNames() {
		if n.Lang == "zh" && (n.Name != "茅台导入" || n.Source != "user") {
			t.Fatalf("zh name = %+v", n)
		}
	}

	// 3. one changed name is the only write
	writeFile(fmt.Sprintf("scope,symbol,lang,name\n%s,600519.SH,zh,茅台导入\n%s,600519.SH,ja,貴州茅台改\n", seed.Scope, seed.Scope))
	res, e = run()
	if e.Error != nil || res.Written != 1 || res.Unchanged != 1 {
		t.Fatalf("one change: %+v %+v", res, e)
	}

	// 4. any problem rejects the whole file: nothing is written, exit 1, problems list the records without names
	writeFile(fmt.Sprintf("scope,symbol,lang,name\n%s,600519.SH,zh,不会写入\n%s,NOPE.XX,zh,x\n,,%d,,y\n%s,600519.SH,zh,冲突\n", seed.Scope, seed.Scope, other, seed.Scope))
	res, e = run()
	codes := map[int]string{}
	for _, p := range res.Problems {
		codes[p.Index] = p.Code
	}
	if e.exit == "" || e.Error != nil || res.Applied || res.Written != 0 ||
		codes[2] != NameProblemUnknown || codes[3] != NameProblemInvalid || codes[4] != NameProblemConflicting || len(codes) != 3 {
		t.Fatalf("problems: %+v %+v", res, e)
	}
	if strings.Contains(string(e.Data), "不会写入") || strings.Contains(string(e.Data), "冲突") {
		t.Fatalf("the result echoes a name: %s", e.Data)
	}
	for _, n := range detailNames() {
		if n.Name == "不会写入" {
			t.Fatalf("a rejected file wrote %+v", n)
		}
	}
	res, e = run("--dry-run")
	if e.exit == "" || len(res.Problems) != 3 || res.Applied {
		t.Fatalf("dry run with problems: %+v %+v", res, e)
	}

	// 5. a symbol without scope resolves when it is unique in the database
	writeFile(fmt.Sprintf("sid,lang,name\n%d,fr,Kweichow\n", stock))
	res, e = run()
	if e.Error != nil || res.Written != 1 || !res.Applied {
		t.Fatalf("by sid: %+v %+v", res, e)
	}
}
