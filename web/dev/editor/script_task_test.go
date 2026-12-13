package editor

import (
	"strconv"
	"testing"
	"time"

	wtask "github.com/banbox/banbot/web/workspace/task"

	"github.com/banbox/banbot/web/scriptmcp"

	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/script"
)

func compileScriptTask(t *testing.T, src string) *script.Program {
	t.Helper()
	prog, err := script.Compile("t", src, script.SlotResearch)
	if err != nil {
		t.Fatal(err)
	}
	return prog
}

func waitScriptTask(t *testing.T, s *Handlers, id int64) *ScriptRunView {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		view, err := s.ScriptRunStatus(t.Context(), id)
		if err != nil {
			t.Fatal(err)
		}
		if view.Status != ormu.BtStatusRunning {
			return view
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("script task did not finish")
	return nil
}

const scriptTaskRows = `const meta = {name:'t', slot:'research'};
function run(ctx){ const rows=[]; for (let i=0;i<250;i++) rows.push([i, 'sym'+i]);
  return {columns:['i','s'], rows: rows, notes:'n'}; }`

func TestScriptRunTaskPagesAndIsIdempotent(t *testing.T) {
	s := newTestDevServer(t.TempDir())
	prog := compileScriptTask(t, scriptTaskRows)
	req := ScriptRunRequest{Key: "k1", Program: prog, AsOfMS: 1700000000000, Params: map[string]any{"a": 1}}
	view, err := s.SubmitScriptRun(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	again, err := s.SubmitScriptRun(t.Context(), req)
	if err != nil || again.TaskID != view.TaskID {
		t.Fatalf("idempotent resubmit: %+v %v", again, err)
	}
	req.AsOfMS++
	if _, err = s.SubmitScriptRun(t.Context(), req); err == nil {
		t.Fatal("same key with different asof must conflict")
	}
	done := waitScriptTask(t, s, view.TaskID)
	if done.Status != ormu.BtStatusDone || done.Info.Hash != prog.Hash || done.Info.AsOfMS != 1700000000000 || done.Info.Rows != 250 {
		t.Fatalf("done view: %+v", done)
	}
	// The row is visible through the task center with its reproduction record.
	task, err := s.scriptRuns.Task(t.Context(), view.TaskID)
	if err != nil || task.Config != prog.Source || task.Mode != ScriptRunMode {
		t.Fatalf("task row: %+v %v", task, err)
	}
	total, offset := 0, 0
	for pages := 0; pages < 10; pages++ {
		page, err := s.ScriptRunResult(t.Context(), view.TaskID, offset, 100)
		if err != nil {
			t.Fatal(err)
		}
		if (offset == 0) != (page.Extra != nil) {
			t.Fatalf("extra only on first page: offset=%d extra=%v", offset, page.Extra)
		}
		if page.TotalRows != 250 {
			t.Fatalf("total rows: %d", page.TotalRows)
		}
		total += len(page.Rows)
		if page.NextOffset == 0 {
			break
		}
		offset = page.NextOffset
	}
	if total != 250 {
		t.Fatalf("paged rows: %d", total)
	}
}

func TestScriptRunTaskFailureAndCancel(t *testing.T) {
	s := newTestDevServer(t.TempDir())
	bad, err := s.SubmitScriptRun(t.Context(), ScriptRunRequest{Key: "bad", AsOfMS: 1,
		Program: compileScriptTask(t, `const meta={name:'t',slot:'research'}; function run(ctx){ throw new Error('boom'); }`)})
	if err != nil {
		t.Fatal(err)
	}
	if v := waitScriptTask(t, s, bad.TaskID); v.Status != ormu.BtStatusFail || v.Info.Error == nil {
		t.Fatalf("failed view: %+v", v)
	}
	spin, err := s.SubmitScriptRun(t.Context(), ScriptRunRequest{Key: "spin", AsOfMS: 1,
		Program: compileScriptTask(t, `const meta={name:'t',slot:'research'}; function run(ctx){ while(true){} }`)})
	if err != nil {
		t.Fatal(err)
	}
	if !s.CanCancelScriptRun(spin.TaskID) {
		t.Fatal("running task must be cancellable")
	}
	cancelled, err := s.CancelScriptRun(t.Context(), spin.TaskID)
	if err != nil || cancelled.Status != wtask.StatusCancelled {
		t.Fatalf("cancel: %+v %v", cancelled, err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for s.CanCancelScriptRun(spin.TaskID) && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if s.CanCancelScriptRun(spin.TaskID) {
		t.Fatal("cancel did not interrupt the interpreter")
	}
	if v, _ := s.ScriptRunStatus(t.Context(), spin.TaskID); v.Status != wtask.StatusCancelled {
		t.Fatalf("status must stay cancelled: %+v", v)
	}
	if _, err = s.SubmitScriptRun(t.Context(), ScriptRunRequest{Key: "x", AsOfMS: 1,
		Program: func() *script.Program {
			p, _ := script.Compile("f", `const meta={name:'f',slot:'filter'}; function filter(ctx){return [];}`, script.SlotFilter)
			return p
		}()}); err == nil {
		t.Fatal("filter slot must be rejected")
	}
}

func TestScriptTaskSubmitterCreatesTask(t *testing.T) {
	s := newTestDevServer(t.TempDir())
	id, err := s.submitScriptTask(t.Context(), scriptmcp.RunRequest{Slot: "research", Source: scriptTaskRows,
		Name: "t", IdempotencyKey: "sub-1", AsOfMS: 5, Params: map[string]any{"x": 1}})
	if err != nil {
		t.Fatal(err)
	}
	n, _ := strconv.ParseInt(id, 10, 64)
	if v := waitScriptTask(t, s, n); v.Status != ormu.BtStatusDone || v.Info.AsOfMS != 5 {
		t.Fatalf("view: %+v", v)
	}
	if _, err = s.submitScriptTask(t.Context(), scriptmcp.RunRequest{Slot: "research", Source: scriptTaskRows, Hash: "bad", AsOfMS: 5}); err == nil {
		t.Fatal("hash pin mismatch must be refused")
	}
}
