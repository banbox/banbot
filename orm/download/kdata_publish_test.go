package download

import (
	"fmt"
	"reflect"
	"testing"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg/errs"
)

func TestPlanDownloadJobs(t *testing.T) {
	const min = int64(60_000)
	cases := []struct {
		name    string
		missing []orm.MSRange
		want    downloadPlan
	}{
		{"none", nil, downloadPlan{}},
		{"one", []orm.MSRange{{Start: 10 * min, Stop: 20 * min}}, downloadPlan{
			ranges: []orm.MSRange{{Start: 10 * min, Stop: 20 * min}}, totalNum: 10, startMS: 10 * min, stopMS: 20 * min}},
		{"unordered spans", []orm.MSRange{{Start: 50 * min, Stop: 60 * min}, {Start: 10 * min, Stop: 15 * min}}, downloadPlan{
			ranges:   []orm.MSRange{{Start: 50 * min, Stop: 60 * min}, {Start: 10 * min, Stop: 15 * min}},
			totalNum: 15, startMS: 10 * min, stopMS: 60 * min}},
	}
	for _, c := range cases {
		got := planDownloadJobs(c.missing, 60)
		if !reflect.DeepEqual(got, c.want) {
			t.Fatalf("%s: plan = %+v, want %+v", c.name, got, c.want)
		}
	}
	// a coarser timeframe divides the bar count
	if got := planDownloadJobs([]orm.MSRange{{Start: 0 + 3600_000, Stop: 3600_000 * 11}}, 3600); got.totalNum != 10 {
		t.Fatalf("1h bars = %d, want 10", got.totalNum)
	}
}

// writeOpsStub records the order of the publish steps and fails the configured one.
type writeOpsStub struct {
	calls   []string
	failAt  string
	failErr *errs.Error
}

func (s *writeOpsStub) step(name string) *errs.Error {
	s.calls = append(s.calls, name)
	if s.failAt == name {
		return s.failErr
	}
	return nil
}

func (s *writeOpsStub) AwaitKlineTimestamp(int32, string, int64) *errs.Error {
	return s.step("await_ts")
}
func (s *writeOpsStub) AwaitKlineCoverage(int32, string, int64, int64) *errs.Error {
	return s.step("await_cover")
}
func (s *writeOpsStub) UpdateKRange(*orm.Instrument, string, int64, int64) *errs.Error {
	return s.step("update_krange")
}
func (s *writeOpsStub) MarkEmpty(_ *orm.Instrument, _ string, start, stop int64) *errs.Error {
	return s.step(fmt.Sprintf("empty %d-%d", start/60_000, stop/60_000))
}
func (s *writeOpsStub) CoverQuietGap(*orm.Instrument, string, int64, int64) *errs.Error {
	return s.step("cover_gap")
}
func (s *writeOpsStub) UpdateBigHyper(_ *orm.Instrument, _ string, start, _ int64) *errs.Error {
	if start == 0 {
		return s.step("hyper0")
	}
	return s.step("hyper")
}

// A QuestDB visibility timeout (or any failed publish step) must keep the insert-job recovery marker and stop the
// chain: nothing after the failed step runs, and a clean publish clears the marker.
func TestPublishDownloadedMarkerAndOrder(t *testing.T) {
	timeout := errs.NewMsg(core.ErrTimeout, "kline rows not visible before timeout")
	res := pipelineResult{saveNum: 3, realStart: 60_000, realEnd: 180_000,
		succDown: []orm.MSRange{{Start: 60_000, Stop: 240_000}}}
	run := &downloadRun{exs: &orm.Instrument{ID: 7}, timeFrame: "1m"}
	res.runs = []orm.MSRange{{Start: 60_000, Stop: 240_000}}
	cases := []struct {
		name      string
		res       pipelineResult
		failAt    string
		wantCalls []string
		wantKeep  bool
		wantErr   bool
	}{
		{"all visible", res, "", []string{"await_ts", "update_krange", "await_cover", "hyper"}, false, false},
		{"timestamp visibility timeout", res, "await_ts", []string{"await_ts"}, true, true},
		{"range update fails", res, "update_krange", []string{"await_ts", "update_krange"}, true, true},
		{"coverage visibility timeout", res, "await_cover", []string{"await_ts", "update_krange", "await_cover"}, true, true},
		{"big hyper fails", res, "hyper", []string{"await_ts", "update_krange", "await_cover", "hyper"}, true, true},
		{"quiet head of a range", pipelineResult{saveNum: 1, realStart: 180_000, realEnd: 180_000, succDown: res.succDown,
			runs: []orm.MSRange{{Start: 180_000, Stop: 240_000}}}, "",
			[]string{"await_ts", "update_krange", "await_cover", "cover_gap", "hyper"}, false, false},
		{"quiet gap visibility timeout", pipelineResult{saveNum: 1, realStart: 180_000, realEnd: 180_000, succDown: res.succDown,
			runs: []orm.MSRange{{Start: 180_000, Stop: 240_000}}}, "cover_gap",
			[]string{"await_ts", "update_krange", "await_cover", "cover_gap"}, true, true},
		{"a long hole is left open for the next download", pipelineResult{saveNum: 2, realStart: 60_000, realEnd: 200 * 60_000,
			succDown: []orm.MSRange{{Start: 60_000, Stop: 201 * 60_000}},
			runs:     []orm.MSRange{{Start: 60_000, Stop: 2 * 60_000}, {Start: 200 * 60_000, Stop: 201 * 60_000}}}, "",
			[]string{"await_ts", "update_krange", "await_cover", "hyper", "empty 2-200"}, false, false},
		{"nothing stored still records fetched ranges", pipelineResult{succDown: res.succDown}, "", []string{"hyper"}, false, false},
	}
	for _, c := range cases {
		ops := &writeOpsStub{failAt: c.failAt, failErr: timeout}
		marker := &insMarker{}
		err := run.publishDownloaded(ops, marker, c.res, nil)
		if (err != nil) != c.wantErr {
			t.Fatalf("%s: err = %v, wantErr %v", c.name, err, c.wantErr)
		}
		if c.wantErr && err != timeout {
			t.Fatalf("%s: err = %v, want the step error unchanged", c.name, err)
		}
		if !reflect.DeepEqual(ops.calls, c.wantCalls) {
			t.Fatalf("%s: calls = %v, want %v", c.name, ops.calls, c.wantCalls)
		}
		if marker.keep != c.wantKeep {
			t.Fatalf("%s: marker kept = %v, want %v", c.name, marker.keep, c.wantKeep)
		}
	}
}

// A span never claims what lies between two fetched ranges, and only gaps longer than a quiet market are holes.
func TestPlanDownloadCoverage(t *testing.T) {
	const m = int64(60_000)
	span := func(a, b int64) orm.MSRange { return orm.MSRange{Start: a * m, Stop: b * m} }
	fetched := []orm.MSRange{span(0, 1000), span(2000, 3000)}
	runs := []orm.MSRange{span(0, 10), span(40, 100), span(500, 900), span(2000, 2100)}
	spans, holes := planDownloadCoverage(nil, m, fetched, runs)
	if want := []orm.MSRange{span(0, 900), span(2000, 2100)}; !reflect.DeepEqual(spans, want) {
		t.Fatalf("spans = %v, want %v", spans, want)
	}
	if want := []orm.MSRange{span(100, 500)}; !reflect.DeepEqual(holes, want) {
		t.Fatalf("holes = %v, want %v", holes, want)
	}
}
