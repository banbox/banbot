package tool

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/cli/cmdkit"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/readmodel"
	"github.com/banbox/banbot/orm/readmodel/readmodeltest"
	"github.com/banbox/banbot/orm/storage/storagetest"
	"github.com/spf13/cobra"
)

var updateGolden = flag.Bool("update", false, "rewrite the golden files")

// TestCatalogPayloadGolden pins the JSON shape of every catalog command: field names, nesting, empty lists
// (never null) and the schema_version. Changing it is a contract change and needs a schema_version decision.
func TestCatalogPayloadGolden(t *testing.T) {
	page := &readmodel.InstrumentPage{Total: 2, Next: "v1.7", Items: []readmodel.Instrument{
		{Sid: 7, Scope: "XSHG", Symbol: "600519.SH", Asset: "stock", Kind: "spot", Base: "600519", Quote: "CNY", Settle: "CNY",
			Multiplier: 1, Tick: 0.01, Lot: 100, MinQty: 100, ListMs: 998928000000, CalendarID: "XSHG", TZ: "Asia/Shanghai", Ver: 1700000000000000,
			Names: []readmodel.Name{{Lang: "en", Name: "Kweichow Moutai", Source: "tushare"}, {Lang: "zh", Name: "贵州茅台", Source: "tushare"}}}}}
	detail := &readmodel.InstrumentDetail{Instrument: page.Items[0], MarginRate: 0, Maker: 0.0003, Taker: 0.0003,
		Aliases: []readmodel.Alias{{Source: "tushare", RawID: "600519.SH", StartMs: 0, EndMs: 0}}}
	payloads := map[string]any{
		"symbols":       SymbolsPage{SchemaVersion: 1, Backend: "timescale", InstrumentPage: page},
		"symbols_empty": SymbolsPage{SchemaVersion: 1, Backend: "questdb", InstrumentPage: &readmodel.InstrumentPage{Items: []readmodel.Instrument{}}},
		"market_snapshot": MarketSnapshotPayload{SchemaVersion: 1, Backend: "timescale", Venue: "tushare", MarketType: "spot",
			Path: "@market_snapshot/tushare_spot.json", SHA256: "00ff", Markets: 2,
			Pending: []catalog.MasterFactGap{{Sid: 9, Key: "XSHG:000001.SZ", Missing: []string{"tick", "calendar_id"}}}},
		"symbol_detail": SymbolDetail{SchemaVersion: 1, Backend: "timescale", Instrument: detail},
		"markets": MarketsPayload{SchemaVersion: 1, Backend: "questdb",
			Markets: []readmodel.MarketSummary{{Label: "cn_stock", Profile: "cn_stock", DataVenue: "tushare", TradeVenue: "", Type: "",
				Assets: []string{"stock"}, Kinds: []string{}, Quotes: []string{}, Settles: []string{}, Instruments: 5300,
				Rules: &readmodel.ProfileView{Name: "cn_stock", Description: "China A-shares", Timezone: "Asia/Shanghai",
					Sessions: []readmodel.SessionPolicy{{Kind: "default", Mode: "continuous"}, {Kind: "open_auc", Mode: "auction"}},
					Capabilities: &readmodel.Capabilities{AdjFactors: true, Fundamentals: true, Maturity: "verified",
						Evidence: readmodel.Evidence{E2E: []string{"entry:TestE2EAShares"}, Rules: []string{}, Paper: []string{}}}}}},
			Scopes: []readmodel.ScopeSummary{{Scope: "XSHG", Instruments: 2200, Assets: map[string]int{"etf": 800, "stock": 1400}}}},
		"calendars": CalendarList{SchemaVersion: 1, Backend: "timescale",
			Calendars: []readmodel.CalendarInfo{{ID: "XSHG", TZ: "Asia/Shanghai", FromDay: 20200101, ToDay: 20261231, Source: "provider", UpdatedMs: 1700000000000},
				{ID: "tpl", TZ: "Asia/Shanghai", FromDay: 20260105, ToDay: 20260109, Source: "template", UpdatedMs: 1700000000000, Schedule: tplSchedule(t)}}},
		"calendar_days": CalendarDetail{SchemaVersion: 1, Backend: "timescale", Truncated: true,
			Calendar: &readmodel.CalendarInfo{ID: "XSHG", TZ: "Asia/Shanghai", FromDay: 20200101, ToDay: 20261231, Source: "provider", UpdatedMs: 1700000000000},
			Days: []readmodel.CalendarDay{{Date: 20260105, HalfDay: false, Sessions: []readmodel.SessionSpan{{Kind: "regular", StartMs: 1767576600000, EndMs: 1767583800000}, {Kind: "regular", StartMs: 1767589200000, EndMs: 1767596400000}},
				Breaks: []readmodel.SessionSpan{{Kind: "break", StartMs: 1767583800000, EndMs: 1767589200000}}}}},
		"ranges": CoverageList{SchemaVersion: 1, Backend: "questdb", Total: 1, Next: "",
			Items: []readmodel.Coverage{{Sid: 7, Table: "bar_stock_1d", Source: "kline", Timeframe: "1d", HasData: true, StartMs: 1, StopMs: 2, Segments: 3}}},
		"ranges_empty":    CoverageList{SchemaVersion: 1, Backend: "timescale", Items: []readmodel.Coverage{}},
		"calendars_empty": CalendarList{SchemaVersion: 1, Backend: "timescale", Calendars: []readmodel.CalendarInfo{}},
		"segments": SegmentList{SchemaVersion: 1, Backend: "questdb",
			Segments: []readmodel.Segment{{Sid: 7, Table: "bar_stock_1d", Timeframe: "1d", StartMs: 1, StopMs: 2, HasData: true}}},
		"sid_export": &readmodel.SIDMapping{SchemaVersion: 1, Source: "instrument", Backend: "timescale", Count: 1,
			Items: []readmodel.SIDEntry{{Scope: "XSHG", Symbol: "600519.SH", Sid: 7}}},
		"sid_verify": readmodel.CompareSIDs([]readmodel.SIDEntry{{Scope: "XSHG", Symbol: "600519.SH", Sid: 9}, {Scope: "XSHG", Symbol: "X", Sid: 8}},
			[]readmodel.SIDEntry{{Scope: "XSHG", Symbol: "600519.SH", Sid: 7}, {Scope: "XSHG", Symbol: "Y", Sid: 8}}),
		"tables_head": readmodel.Tables()[:1],
	}
	raw, err := json.MarshalIndent(cmdkit.NormalizeEmptyCollections(payloads), "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	raw = append(raw, '\n')
	path := filepath.Join("testdata", "catalog_payloads.golden.json")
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
		t.Fatalf("the catalog JSON shape changed; review and run go test ./cli/tool -run TestCatalogPayloadGolden -update\n%s", raw)
	}
}

func tplSchedule(t *testing.T) *readmodel.Schedule {
	t.Helper()
	sc, err := readmodel.ParseSchedule(`{"tz":"Asia/Shanghai","sessions":[{"kind":"regular","days":0,"start":570,"end":690},{"kind":"regular","days":0,"start":780,"end":900}]}`)
	if err != nil {
		t.Fatal(err)
	}
	return sc
}

func TestCatalogCommandsRejectBadArguments(t *testing.T) {
	for name, tc := range map[string]struct {
		cmd  *cobra.Command
		args []string
		code string
	}{
		"limit":       {NewSymbols(), []string{"--limit", "0"}, "invalid_arguments"},
		"asset":       {NewSymbols(), []string{"--asset", "bitcoin"}, "invalid_arguments"},
		"kind":        {NewSymbols(), []string{"--kind", "swap"}, "invalid_arguments"},
		"calendar":    {NewCalendar(), []string{"--id", "a", "--sid", "1"}, "invalid_arguments"},
		"segments":    {NewRanges(), []string{"--segments"}, "invalid_arguments"},
		"has-data":    {NewRanges(), []string{"--has-data", "maybe"}, "invalid_arguments"},
		"sid mapping": {newSidVerify(), nil, "invalid_arguments"},
		"sid source":  {newSidExport(), []string{"--from", "nowhere"}, "invalid_arguments"},
		"no config":   {NewMarkets(), []string{"--no-default"}, "invalid_config"},
	} {
		env := runJSON(t, tc.cmd, append(tc.args, "--json"))
		if env.Error == nil || env.Error.Code != tc.code {
			t.Errorf("%s: envelope %+v, want error %s", name, env, tc.code)
		}
	}
}

type envelope struct {
	Version int             `json:"version"`
	Data    json.RawMessage `json:"data"`
	Error   *struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	} `json:"error"`
	exit string
}

func runJSON(t *testing.T, cmd *cobra.Command, args []string) envelope {
	t.Helper()
	var out, errOut bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&errOut)
	cmd.SetArgs(args)
	cmd.SilenceUsage, cmd.SilenceErrors = true, true
	cmdkit.SetJSONQueryInvocation(cmd, args)
	execErr := cmd.ExecuteContext(context.Background())
	var env envelope
	if out.Len() > 0 {
		if err := json.Unmarshal(out.Bytes(), &env); err != nil {
			t.Fatalf("output is not one JSON envelope: %v\n%s", err, out.String())
		}
	}
	if execErr != nil {
		env.exit = execErr.Error()
	}
	return env
}

func TestRealDBQuestCatalogCommands(t *testing.T) {
	realDBCatalogCommands(t, ormtest.RealDBQuestEnv, "questdb")
}

func TestRealDBTimescaleCatalogCommands(t *testing.T) {
	realDBCatalogCommands(t, ormtest.RealDBPgEnv, "timescale")
}

// realDBCatalogCommands runs every catalog command, with --json, against a seeded real database of the backend
// through a configuration file, the way a tool outside the process would.
func realDBCatalogCommands(t *testing.T, env, dbType string) {
	st, dataDir := storagetest.RealDBOpen(t, env, dbType)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	seed := readmodeltest.Seed(ctx, t, st, dataDir)
	stock := seed.Sids["600519.SH"]

	cfgPath := filepath.Join(t.TempDir(), "config.yml")
	yml := fmt.Sprintf("database:\n  url: %q\n  db_type: %s\nmarkets:\n  cn_stock:\n    venue: %s\n    profile: cn_stock\n    asset: [stock]\n",
		os.Getenv(env), dbType, seed.Scope)
	if err := os.WriteFile(cfgPath, []byte(yml), 0o600); err != nil {
		t.Fatal(err)
	}
	base := []string{"--json", "--no-default", "--config", cfgPath}
	run := func(cmd *cobra.Command, args ...string) json.RawMessage {
		t.Helper()
		e := runJSON(t, cmd, append(args, base...))
		if e.Error != nil || e.exit != "" {
			t.Fatalf("%v: error %+v exit %q", args, e.Error, e.exit)
		}
		if e.Version != cmdkit.SchemaVersion {
			t.Fatalf("envelope version %d", e.Version)
		}
		return e.Data
	}
	decode := func(raw json.RawMessage, into any) {
		t.Helper()
		if err := json.Unmarshal(raw, into); err != nil {
			t.Fatalf("%v\n%s", err, raw)
		}
	}
	wantBackend := map[string]string{"questdb": "questdb", "timescale": "timescale"}[dbType]

	var symbols struct {
		SchemaVersion int    `json:"schema_version"`
		Backend       string `json:"backend"`
		Total         int    `json:"total"`
		Next          string `json:"next"`
		Items         []struct {
			Sid    int32  `json:"sid"`
			Symbol string `json:"symbol"`
		} `json:"items"`
	}
	decode(run(NewSymbols(), "--scope", seed.Scope, "--asset", "stock", "--q", "6005"), &symbols)
	if symbols.SchemaVersion != 1 || symbols.Backend != wantBackend || symbols.Total == 0 || symbols.Items[0].Sid != stock {
		t.Fatalf("symbols = %+v, want sid %d", symbols, stock)
	}
	decode(run(NewSymbols(), "--scope", seed.Scope, "--q", "贵州"), &symbols) // a venue name the reader does not choose still matches
	if symbols.Total != 1 || symbols.Items[0].Sid != stock {
		t.Fatalf("symbols --q by name = %+v, want only sid %d", symbols, stock)
	}
	decode(run(NewSymbols(), "--market", "cn_stock", "--limit", "1"), &symbols)
	if symbols.Total < 2 || len(symbols.Items) != 1 || symbols.Next == "" {
		t.Fatalf("market symbols = %+v", symbols)
	}
	var detail struct {
		Instrument struct {
			Symbol  string `json:"symbol"`
			Aliases []struct {
				Source string `json:"source"`
			} `json:"aliases"`
			Names []readmodel.Name `json:"names"`
		} `json:"instrument"`
	}
	decode(run(NewSymbols(), "--sid", fmt.Sprint(stock)), &detail)
	if wantNames := []readmodel.Name{{Lang: "en", Name: seed.Names["en"][0], Source: seed.Names["en"][1]},
		{Lang: "zh", Name: seed.Names["zh"][0], Source: seed.Names["zh"][1]}}; !slices.Equal(detail.Instrument.Names, wantNames) {
		t.Fatalf("detail names = %+v, want %+v", detail.Instrument.Names, wantNames)
	}
	if detail.Instrument.Symbol != "600519.SH" || len(detail.Instrument.Aliases) != 1 {
		t.Fatalf("detail = %+v", detail)
	}
	// --exchange/--scope match the instrument's scope (its listing exchange), --venue the venues that carry it:
	// the alias source finds the instrument through --venue only
	srcVenue := detail.Instrument.Aliases[0].Source
	for name, c := range map[string]struct {
		args []string
		want int
	}{
		"venue":         {[]string{"--venue", srcVenue}, 1},
		"exchange only": {[]string{"--exchange", srcVenue}, 0},
		"scope + venue": {[]string{"--exchange", seed.Scope, "--venue", srcVenue}, 1},
		"scope venue":   {[]string{"--venue", seed.Scope, "--asset", "stock", "--q", "6005"}, 1},
		"unknown venue": {[]string{"--venue", "nosuchvenue"}, 0},
	} {
		decode(run(NewSymbols(), c.args...), &symbols)
		if symbols.Total != c.want {
			t.Fatalf("symbols %s %v = %+v, want %d", name, c.args, symbols, c.want)
		}
	}
	// tool market-snapshot writes the file the venue option loads, and reports its digest
	snapDir := t.TempDir()
	var snap MarketSnapshotPayload
	decode(run(NewMarketSnapshot(), "--venue", seed.Scope, "--type", "spot", "--datadir", snapDir), &snap)
	body, err := os.ReadFile(filepath.Join(snapDir, "market_snapshot", seed.Scope+"_spot.json"))
	if err != nil {
		t.Fatal(err)
	}
	if sum := sha256.Sum256(body); snap.SHA256 != hex.EncodeToString(sum[:]) || snap.Markets == 0 || snap.Venue != seed.Scope ||
		snap.Path != "@market_snapshot/"+seed.Scope+"_spot.json" || snap.Pending == nil || snap.Backend != wantBackend {
		t.Fatalf("market-snapshot = %+v (file %d bytes)", snap, len(body))
	}
	if e := runJSON(t, NewMarketSnapshot(), append([]string{"--venue", seed.Scope, "--type", "swap", "--datadir", snapDir}, base...)); e.Error == nil || e.Error.Code != "invalid_arguments" {
		t.Fatalf("bad market type envelope = %+v", e)
	}
	if e := runJSON(t, NewSymbols(), append([]string{"--sid", "2000000000"}, base...)); e.Error == nil || e.Error.Code != "not_found" {
		t.Fatalf("unknown sid envelope = %+v", e)
	}
	if e := runJSON(t, NewSymbols(), append([]string{"--market", "nope"}, base...)); e.Error == nil || e.Error.Code != "invalid_arguments" {
		t.Fatalf("unknown market envelope = %+v", e)
	}
	if e := runJSON(t, NewSymbols(), append([]string{"--cursor", "zzz"}, base...)); e.Error == nil || e.Error.Code != "invalid_arguments" {
		t.Fatalf("bad cursor envelope = %+v", e)
	}

	var markets struct {
		Markets []struct {
			Label       string `json:"label"`
			Instruments int    `json:"instruments"`
			Rules       *struct {
				Timezone string `json:"timezone"`
			} `json:"rules"`
		} `json:"markets"`
		Scopes []struct {
			Scope string `json:"scope"`
		} `json:"scopes"`
		Tables []json.RawMessage `json:"tables"`
	}
	decode(run(NewMarkets(), "--tables"), &markets)
	if len(markets.Markets) != 1 || markets.Markets[0].Label != "cn_stock" || markets.Markets[0].Instruments == 0 ||
		len(markets.Scopes) == 0 || len(markets.Tables) < 8 || markets.Markets[0].Rules == nil || markets.Markets[0].Rules.Timezone != "Asia/Shanghai" {
		t.Fatalf("markets = %+v", markets)
	}

	var cal struct {
		Calendar struct {
			ID string `json:"id"`
		} `json:"calendar"`
		Days      []json.RawMessage `json:"days"`
		Truncated bool              `json:"truncated"`
	}
	var calList struct {
		Calendars []struct {
			ID string `json:"id"`
		} `json:"calendars"`
	}
	waitFor(t, func() error {
		decode(run(NewCalendar()), &calList)
		for _, c := range calList.Calendars {
			if c.ID == seed.CalendarID {
				return nil
			}
		}
		return fmt.Errorf("calendar %s not listed: %+v", seed.CalendarID, calList)
	})
	decode(run(NewCalendar(), "--sid", fmt.Sprint(stock), "--limit", "2"), &cal)
	if cal.Calendar.ID != seed.CalendarID || len(cal.Days) != 2 || !cal.Truncated {
		t.Fatalf("calendar = %+v", cal)
	}

	var ranges struct {
		Total    int               `json:"total"`
		Items    []json.RawMessage `json:"items"`
		Segments []json.RawMessage `json:"segments"`
	}
	waitFor(t, func() error {
		decode(run(NewRanges(), "--sid", fmt.Sprint(stock)), &ranges)
		if ranges.Total != 3 {
			return fmt.Errorf("ranges = %+v", ranges)
		}
		return nil
	})
	decode(run(NewRanges(), "--sid", fmt.Sprint(stock), "--segments", "--table", "bar_stock_1d"), &ranges)
	if len(ranges.Segments) != 2 {
		t.Fatalf("segments = %+v", ranges)
	}

	// export -> file -> verify round trip, then a deliberately wrong mapping exits 1 with the differences
	file := filepath.Join(t.TempDir(), "sids.json")
	run(newSidExport(), "--scope", seed.Scope, "--out", file)
	var verified struct {
		OK      bool `json:"ok"`
		Matched int  `json:"matched"`
	}
	decode(run(newSidVerify(), "--mapping", file), &verified)
	if !verified.OK || verified.Matched != len(seed.Sids) {
		t.Fatalf("verify = %+v", verified)
	}
	raw, _ := os.ReadFile(file)
	wrong := filepath.Join(t.TempDir(), "wrong.json")
	if err := os.WriteFile(wrong, []byte(strings.Replace(string(raw), fmt.Sprintf(`"sid": %d`, stock), `"sid": 1999999999`, 1)), 0o600); err != nil {
		t.Fatal(err)
	}
	e := runJSON(t, newSidVerify(), append([]string{"--mapping", wrong}, base...))
	if e.exit == "" || e.Error != nil || !strings.Contains(string(e.Data), `"conflicts":[{`) {
		t.Fatalf("verify wrong mapping: exit %q envelope %+v", e.exit, e)
	}
	if strings.Contains(string(raw), os.Getenv(env)) {
		t.Fatal("the export leaks the database URL")
	}
}

func waitFor(t *testing.T, check func() error) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		err := check()
		if err == nil {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal(err)
		}
		time.Sleep(100 * time.Millisecond)
	}
}
