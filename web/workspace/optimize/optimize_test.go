package optimize

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/opt"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/workspace/task/sched"
)

func TestPrepareLaunchRejectsBadRequests(t *testing.T) {
	cfg := &config.Config{TimeRange: &config.TimeTuple{StartMS: 1000, EndMS: 2000}}
	for name, req := range map[string]Request{
		"sampler": {Sampler: "nope"},
		"picker":  {Picker: "nope"},
		"rounds":  {Rounds: 501},
		"workers": {Concurrency: 5},
	} {
		if _, err := PrepareLaunch(req, cfg); err == nil {
			t.Fatalf("%s: request accepted", name)
		}
	}
	flat := &config.Config{TimeRange: &config.TimeTuple{StartMS: 2000, EndMS: 2000}}
	if _, err := PrepareLaunch(Request{}, flat); err == nil {
		t.Fatal("empty time range accepted")
	}
}

func TestReadDetailValidatesTrialAndFile(t *testing.T) {
	dir := t.TempDir()
	task := &ormu.Task{Path: "run-a", Mode: "optimize"}
	results := filepath.Join(dir, "optimize", "run-a", sched.ResultsDir, "detail")
	if err := os.MkdirAll(results, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(results, "abcdefghijkl.json"), []byte(`{"x":1}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := ReadDetail(dir, task, "bad"); !errors.Is(err, sched.ErrInvalid) {
		t.Fatalf("bad id = %v", err)
	}
	if _, err := ReadDetail(dir, task, "zzzzzzzzzzzz"); !errors.Is(err, sched.ErrNotFound) {
		t.Fatalf("missing detail = %v", err)
	}
	raw, err := ReadDetail(dir, task, "abcdefghijkl")
	if err != nil || string(raw) != `{"x":1}` {
		t.Fatalf("detail = %s, %v", raw, err)
	}
	out := filepath.Join(dir, "optimize", "run-a", sched.ResultsDir, "x"+opt.TrialFileSuffix)
	if err := os.WriteFile(out, []byte(`{"id":"t1","phase":"union"}`+"\n"+`{"id":"t2"}`+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	res, err := ReadResults(dir, task, false)
	if err != nil || len(res.Trials) != 1 || res.Trials[0].ID != "t2" {
		t.Fatalf("results = %+v, %v", res, err)
	}
}

func TestPageCursorRoundTrip(t *testing.T) {
	got, err := parseCursor(cursor{Trials: 3, Windows: 7}.String())
	if err != nil || got != (cursor{Trials: 3, Windows: 7}) {
		t.Fatalf("cursor=%+v err=%v", got, err)
	}
	if zero, err := parseCursor(""); err != nil || zero != (cursor{}) {
		t.Fatalf("first page: %+v %v", zero, err)
	}
	for _, bad := range []string{"%%%", cursor{Trials: -1}.String()} {
		if _, err := parseCursor(bad); err == nil {
			t.Errorf("cursor %q accepted", bad)
		}
	}
	r := &Results{Trials: make([]opt.WorkbenchTrial, 3), Windows: make([]opt.WorkbenchWindow, 1)}
	first, err := r.Page("", 2)
	if err != nil || len(first.Trials) != 2 || len(first.Windows) != 1 || first.NextCursor == "" {
		t.Fatalf("first page: %+v %v", first, err)
	}
	last, err := r.Page(first.NextCursor, 2)
	if err != nil || len(last.Trials) != 1 || len(last.Windows) != 0 || last.NextCursor != "" {
		t.Fatalf("last page: %+v %v", last, err)
	}
}
