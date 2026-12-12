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
