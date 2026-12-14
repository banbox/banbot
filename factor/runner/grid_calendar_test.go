package runner

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	fcore "github.com/banbox/banbot/factor/core"
	finput "github.com/banbox/banbot/factor/input"
	fportfolio "github.com/banbox/banbot/factor/portfolio"
	"github.com/banbox/banbot/factor/research"
	fstore "github.com/banbox/banbot/factor/store"
	"github.com/banbox/banbot/internal/fsroot"
	"github.com/banbox/banbot/market/calendar"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg/utils"
)

// sessionCalendar expands weekday templates of a market (tz, [start,end) local minutes) over 2024.
func sessionCalendar(t testing.TB, tz string, from, to int32, holidays []int32, sessions ...calendar.Template) *calendar.Calendar {
	t.Helper()
	spec := calendar.TemplateSpec{TZ: tz, From: from, To: to, Holidays: holidays, Sessions: sessions}
	days, err := calendar.ExpandTemplates(spec)
	if err != nil {
		t.Fatal(err)
	}
	cal, err := calendar.New(days, tz, &calendar.Options{From: from, To: to})
	if err != nil {
		t.Fatal(err)
	}
	return cal
}

func aShareCal(t testing.TB) *calendar.Calendar {
	return sessionCalendar(t, "Asia/Shanghai", 20240101, 20241231, []int32{20240101, 20240209, 20240212, 20240213, 20240214, 20240215, 20240216},
		calendar.Template{Kind: calendar.KindRegular, Start: 570, End: 690}, calendar.Template{Kind: calendar.KindRegular, Start: 780, End: 900})
}

// usCal is the regular session only (09:30-16:00 New York); the DST change of 2024-03-10 falls inside the window.
func usCal(t testing.TB) *calendar.Calendar {
	return sessionCalendar(t, "America/New_York", 20240101, 20241231, []int32{20240101, 20240115, 20240219, 20240329},
		calendar.Template{Kind: calendar.KindRegular, Start: 570, End: 960})
}

// sessionArchiveConfig is an archive of `bars` consecutive bars of timeframe tf on cal starting at the first bar
// whose label is at or after fromMS, for 12 instruments: kline rows labelled and ended as the calendar says
// (TimeMS = label, EndMS = real end, EventTime = EndMS), a price tick one minute after every bar end. It returns the
// config and the bar ends.
func sessionArchiveConfig(t testing.TB, cal *calendar.Calendar, tf string, fromMS int64, bars int) (Config, []int64) {
	t.Helper()
	tfMS := int64(utils.TFToSecs(tf)) * 1000
	grid := cal.Bind(tfMS)
	store, _ := fstore.NewVersionStore(200000)
	put := func(source, freq string, sid int32, at, end int64, values map[string]any) {
		t.Helper()
		err := store.Put(fstore.VersionRecord{Series: orm.DataSeries{Source: source, TimeFrame: freq, Sid: sid, TimeMS: at, EndMS: end, Closed: true, Values: values}, EventTime: end, AvailableAt: end, IngestedAt: end, Revision: 1, SourceVersion: "v1"})
		if err != nil {
			t.Fatal(err)
		}
	}
	var sids []int32
	symbols := map[int32]string{}
	var ends []int64
	label := grid.First(fromMS)
	for i := 0; i < bars; i++ {
		ends = append(ends, grid.BarEnd(label))
		label = grid.Next(label)
	}
	for i := 0; i < 12; i++ {
		sid := int32(i + 1)
		sids = append(sids, sid)
		symbols[sid] = fmt.Sprint("asset", sid)
		label := grid.First(fromMS)
		for bar := 0; bar < bars; bar++ {
			end := grid.BarEnd(label)
			price := 100 + float64(i+1)*float64(bar+1) + float64((bar*bar+i)%7)
			put("kline", tf, sid, label, end, map[string]any{"close": price, "volume": float64(1000 + bar)})
			put("tick", "event", sid, end+60000, end+60000, map[string]any{"price": price})
			put("funding", "event", sid, end+120000, end+120000, map[string]any{"rate": .0001})
			label = grid.Next(label)
		}
	}
	path := filepath.Join(t.TempDir(), "raw.gob")
	if _, err := store.Export(path); err != nil {
		t.Fatal(err)
	}
	cfg := Config{
		Mode:           Weights,
		AccountConfig:  AccountConfig{StrategyID: "s", AccountID: "a", InitialNAV: 10000},
		DecisionConfig: DecisionConfig{DecisionInterval: tfMS, LatencyMS: 1, ExpiryMS: 60000, Factor: research.DefaultMomentumVolConfig()},
		InputConfig: InputConfig{
			Chunks:        []finput.Chunk{{Path: path, From: fromMS, To: ends[len(ends)-1] + 180000}},
			Files:         fsroot.UnconfinedGrant(),
			Snapshot:      fcore.SnapshotSpec{Universe: fcore.Universe{Version: "u", Investable: sids, Reference: sids, Tradable: sids, Evaluation: sids, Tracked: sids, Static: true}, SIDMap: symbols, Schemas: map[string]string{"kline": "s1", "tick": "s1", "funding": "s1"}, SourceVersions: map[string]string{"kline": "v1", "tick": "v1", "funding": "v1"}, VisibilityPolicy: "available-at", AdjustmentVersion: "raw"},
			Prices:        PriceStream{Source: "tick", TimeFrame: "event", Field: "price"},
			FundingSource: "funding",
		},
		OutputConfig: OutputConfig{
			MaxRecords: 200000, MaxPending: 10,
			Manifest: research.ManifestSpec{CodeRevision: "test", Currency: "USD", Portfolio: research.PortfolioDefinition{K: 3, LongNotional: .5, ShortNotional: .5, Mode: fportfolio.Full},
				Labels: []research.LabelSpec{{Name: "next", Kind: research.ExecutableReturn, Horizon: tfMS, PeriodsPerYear: 252, Overlapping: true}}, Costs: research.CostSpec{FeeRate: .001, SlippageRate: .001, FundingPolicy: "required-stream"}},
		},
	}
	cfg.Factor.TimeFrame = tf
	return cfg, ends
}

type gridCase struct {
	name string
	cal  func(testing.TB) *calendar.Calendar
	tf   string
	from string // YYYY-MM-DD, local midnight of the first bar
	tz   string
	bars int
}

var gridCases = []gridCase{
	{"ashare-1d", aShareCal, "1d", "2024-02-19", "Asia/Shanghai", 30},
	{"ashare-1h", aShareCal, "1h", "2024-02-19", "Asia/Shanghai", 80},
	{"ashare-1w", aShareCal, "1w", "2024-02-19", "Asia/Shanghai", 16},
	{"us-1d-dst", usCal, "1d", "2024-02-26", "America/New_York", 30},
	{"us-1h-dst", usCal, "1h", "2024-03-04", "America/New_York", 80},
}

func (g gridCase) fromMS(t testing.TB) int64 {
	loc, err := time.LoadLocation(g.tz)
	if err != nil {
		t.Fatal(err)
	}
	at, err := time.ParseInLocation("2006-01-02", g.from, loc)
	if err != nil {
		t.Fatal(err)
	}
	return at.UnixMilli()
}

// A daily bar of a session market is labelled with the local midnight of its trading day and ends at the session
// close; the decision grid must be those closes (not UTC midnights), also across a DST change.
func TestDecisionGridFollowsSessionCalendar(t *testing.T) {
	for _, c := range gridCases {
		t.Run(c.name, func(t *testing.T) {
			cal := c.cal(t)
			cfg, ends := sessionArchiveConfig(t, cal, c.tf, c.fromMS(t), c.bars)
			cfg.GridCalendar, cfg.GridCalendarID = cal, "cal"
			out := &Capture{Targets: map[int64]map[int32]float64{}}
			r, err := Run(context.Background(), cfg, nil, out)
			if err != nil {
				t.Fatal(err)
			}
			if r.Decisions != len(ends) || r.Incomplete != 0 || len(r.Issues) != 0 {
				t.Fatalf("decisions=%d incomplete=%d issues=%v, want %d/0/none", r.Decisions, r.Incomplete, r.Issues, len(ends))
			}
			want := map[int64]bool{}
			for _, end := range ends {
				want[end] = true
			}
			for at := range out.Targets {
				if !want[at] {
					t.Fatalf("decision at %s is not a bar end of the calendar", time.UnixMilli(at).UTC().Format(time.RFC3339))
				}
			}
		})
	}
}

// The same data on the UTC epoch grid (calendar not bound) decides nothing and says why: a typed error issue with
// the counts and the phase of the bars found, and the run is reported incomplete.
func TestMisalignedGridEndsWithTypedIssue(t *testing.T) {
	for _, c := range gridCases {
		t.Run(c.name, func(t *testing.T) {
			cfg, ends := sessionArchiveConfig(t, c.cal(t), c.tf, c.fromMS(t), c.bars)
			r, err := Run(context.Background(), cfg, nil, &Capture{Targets: map[int64]map[int32]float64{}})
			if err != nil {
				t.Fatal(err)
			}
			if r.Decisions >= len(ends) {
				t.Fatalf("decisions=%d of %d bars on a grid the data does not follow", r.Decisions, len(ends))
			}
			if len(r.Issues) != 1 {
				t.Fatalf("issues=%v", r.Issues)
			}
			issue := r.Issues[0]
			g := issue.Grid
			if issue.Path != "run_timeframes" || g == nil {
				t.Fatalf("issue=%+v", issue)
			}
			// a daily or weekly session grid shares no instant with the UTC grid: every round is rejected (error). An
			// hourly one shares the whole hours (a 14:00 close), so only the half-hour closes are reported (warning)
			wantCode, wantSeverity := research.IssueGridMisaligned, research.IssueError
			if c.tf == "1h" {
				wantCode, wantSeverity = research.IssueGridPartlyMisaligned, research.IssueWarning
			}
			if issue.Code != wantCode || issue.Severity != wantSeverity {
				t.Fatalf("issue=%+v", issue)
			}
			if g.MisalignedRows == 0 || g.RequiredRows < g.MisalignedRows || (issue.Severity == research.IssueError) != (g.Share >= g.Threshold) || g.Calendar != "24x7" || g.Timeframe != c.tf || g.FoundOffsetMS <= 0 || len(g.Samples) == 0 || g.ExpectedPhase == g.FoundPhase {
				t.Fatalf("grid evidence=%+v", g)
			}
			if s := g.Samples[0]; s.Source != "kline" || s.FoundEnd == 0 || s.Symbol == "" {
				t.Fatalf("sample=%+v", s)
			}
			if art := makeRunArtifact(r, nil); issue.Severity == research.IssueError && art.Status != "incomplete" {
				t.Fatalf("status=%s for a %s issue", art.Status, issue.Severity)
			}
		})
	}
}

// A decision at a grid time sees the bars that ended at or before it, never the bar of the next day although that
// bar's label (local midnight) lies before the close: the daily bar becomes visible at its end.
func TestDailyBarVisibleAtItsEndNotItsLabel(t *testing.T) {
	cal := aShareCal(t)
	grid := cal.Bind(86400000)
	label := grid.First(time.Date(2024, 2, 19, 0, 0, 0, 0, time.FixedZone("CST", 8*3600)).UnixMilli())
	end := grid.BarEnd(label)
	if label >= end || end-label != 15*3600000 {
		t.Fatalf("label %d end %d", label, end)
	}
	row := func(at int64) fstore.VersionRecord {
		return fstore.VersionRecord{Series: orm.DataSeries{Source: "kline", TimeFrame: "1d", Sid: 1, TimeMS: label, EndMS: end, Closed: true, Values: map[string]any{"close": 1.0}},
			EventTime: end, AvailableAt: at, IngestedAt: at, Revision: 1, SourceVersion: "v1"}
	}
	spec := fcore.SnapshotSpec{Universe: fcore.Universe{Version: "u", Investable: []int32{1}, Reference: []int32{1}}, SIDMap: map[int32]string{1: "a"}, Schemas: map[string]string{"kline": "s"}, SourceVersions: map[string]string{"kline": "v1"}, VisibilityPolicy: "p"}
	reqs := []fcore.Requirement{{SID: 1, Source: "kline", TimeFrame: "1d", EventTime: end}}
	// a decision on the label (the local midnight, before the close) must not see the bar
	spec.GridTime, spec.DecisionTime = label, label
	if _, err := fcore.Freeze(spec, []fstore.VersionRecord{row(end)}, []fcore.Requirement{{SID: 1, Source: "kline", TimeFrame: "1d", EventTime: label}}); err != nil {
		t.Fatal(err)
	}
	snap, err := fcore.Freeze(spec, []fstore.VersionRecord{row(end)}, []fcore.Requirement{{SID: 1, Source: "kline", TimeFrame: "1d", EventTime: label}})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := snap.Row(1, "kline", "1d"); ok {
		t.Fatal("a daily bar was visible at its label, before its close")
	}
	spec.GridTime, spec.DecisionTime = end, end
	snap, err = fcore.Freeze(spec, []fstore.VersionRecord{row(end)}, reqs)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := snap.Row(1, "kline", "1d"); !ok || !snap.Status().Ready {
		t.Fatal("the daily bar is not visible at its close")
	}
}
