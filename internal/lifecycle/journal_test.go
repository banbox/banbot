package lifecycle

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"testing"
	"time"
)

func openTestJournal(t testing.TB, path string) *Journal {
	t.Helper()
	j := Open(path)
	if j == nil {
		t.Fatal("journal unavailable")
	}
	t.Cleanup(func() { j.Finish(nil) })
	return j
}

func readTestSnapshot(t *testing.T, path string) Snapshot {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var saved Snapshot
	if err := json.Unmarshal(data, &saved); err != nil {
		t.Fatal(err)
	}
	return saved
}

func assertChange(t *testing.T, changes <-chan struct{}, want bool) {
	t.Helper()
	select {
	case <-changes:
		if !want {
			t.Fatal("unexpected journal notification")
		}
	default:
		if want {
			t.Fatal("missing journal notification")
		}
	}
}

func TestJournalDisabled(t *testing.T) {
	for _, path := range []string{"", filepath.Join(t.TempDir(), "missing", "journal.json"), t.TempDir()} {
		j := Open(path)
		if j != nil {
			j.Finish(nil)
			t.Fatalf("Open(%q) should be disabled", path)
		}
		j.Record("phase", "ok")
		j.BeginStop()
		j.Finish(errors.New("failure"))
		if j.Snapshot() != (Snapshot{}) || j.Changes() != nil {
			t.Fatal("disabled journal exposed state")
		}
	}
}

func TestJournalPreviousAndNotifications(t *testing.T) {
	path := filepath.Join(t.TempDir(), "journal.json")
	j := openTestJournal(t, path)
	if second := Open(path); second != nil {
		second.Finish(nil)
		t.Fatal("second writer acquired journal")
	}
	changes := j.Changes()
	j.Record("ready", "ok")
	assertChange(t, changes, true)
	changes = j.Changes()
	j.BeginStop()
	assertChange(t, changes, true)
	changes = j.Changes()
	j.BeginStop()
	assertChange(t, changes, false)
	beforeFinish := j.Snapshot().Current
	wantKinds := []string{"ready", "stop_requested", "cancel_orders", "order_finality", "positions"}
	wantResults := []string{"ok", "started", "not_performed", "not_performed", "not_performed"}
	if len(beforeFinish.Events) != len(wantKinds) || beforeFinish.StoppedMS != 0 {
		t.Fatalf("unexpected pending shutdown: %+v", beforeFinish)
	}
	for i, event := range beforeFinish.Events {
		if event.Kind != wantKinds[i] || event.Result != wantResults[i] || event.AtMS == 0 {
			t.Fatalf("unexpected event at %d: %+v", i, event)
		}
	}
	j.Finish(fmt.Errorf("wrapped: %w", context.Canceled))
	assertChange(t, changes, true)
	finished := j.Snapshot().Current
	if events := finished.Events; len(events) != len(wantKinds)+1 || events[len(events)-1].Kind != "stopped" || events[len(events)-1].Result != "ok" || finished.StoppedMS == 0 {
		t.Fatalf("unexpected completed shutdown: %+v", finished)
	}
	changes = j.Changes()
	j.Finish(errors.New("ignored"))
	j.Record("ignored", "ignored")
	j.BeginStop()
	assertChange(t, changes, false)
	if got := j.Snapshot().Current; !reflect.DeepEqual(got, finished) {
		t.Fatalf("finished run changed: %+v", got)
	}

	reopened := openTestJournal(t, path)
	snapshot := reopened.Snapshot()
	if snapshot.Current.StartedMS == 0 || snapshot.Current.StoppedMS != 0 || len(snapshot.Current.Events) != 0 || !reflect.DeepEqual(snapshot.Previous, finished) {
		t.Fatalf("unexpected reopened snapshot: %+v", snapshot)
	}
	snapshot.Previous.Events[0].Kind = "tampered"
	reopened.Record("ready", "ok")
	snapshot = reopened.Snapshot()
	snapshot.Current.Events[0].Kind = "tampered"
	got := reopened.Snapshot()
	if got.Current.Events[0].Kind != "ready" || !reflect.DeepEqual(got.Previous, finished) || !reflect.DeepEqual(got, readTestSnapshot(t, path)) {
		t.Fatalf("snapshot mutations leaked into journal: %+v", got)
	}
}

type pointerError struct{}

func (*pointerError) Error() string { return "private details" }

func TestJournalFinishResult(t *testing.T) {
	var nilError *pointerError
	for _, tc := range []struct {
		name    string
		err     error
		want    string
		failure bool
	}{
		{name: "nil pointer", err: nilError, want: "ok"},
		{name: "joined cancellations", err: errors.Join(context.Canceled, fmt.Errorf("wrapped: %w", context.Canceled)), want: "ok"},
		{name: "joined failure", err: fmt.Errorf("wrapped: %w", errors.Join(context.Canceled, &pointerError{})), want: "failed", failure: true},
		{name: "deadline", err: context.DeadlineExceeded, want: "failed", failure: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "journal.json")
			j := openTestJournal(t, path)
			j.Finish(tc.err)
			run := readTestSnapshot(t, path).Current
			want := []Event{{AtMS: run.StoppedMS, Kind: "stopped", Result: tc.want}}
			if tc.failure {
				want = append([]Event{{AtMS: run.StoppedMS, Kind: "error", Result: "failed"}}, want...)
			}
			if run.StoppedMS == 0 || !slices.Equal(run.Events, want) {
				t.Fatalf("unexpected terminal events: %+v", run)
			}
		})
	}
}

func TestJournalRecoversAfterWriteFailure(t *testing.T) {
	path := filepath.Join(t.TempDir(), "journal.json")
	j := openTestJournal(t, path)
	saved := path + ".saved"
	if err := os.Rename(path, saved); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(path, 0o700); err != nil {
		t.Fatal(err)
	}
	changes := j.Changes()
	j.Record("ready", "ok")
	assertChange(t, changes, true)
	if got := j.Snapshot().Current.Events; len(got) != 1 || got[0].Kind != "ready" {
		t.Fatalf("in-memory transition lost: %+v", got)
	}
	if got := readTestSnapshot(t, saved).Current.Events; len(got) != 0 {
		t.Fatalf("previous on-disk state changed: %+v", got)
	}
	if temps, err := filepath.Glob(filepath.Join(filepath.Dir(path), ".lifecycle-*")); err != nil || len(temps) != 0 {
		t.Fatalf("temporary files after failed replace: %v, %v", temps, err)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	j.BeginStop()
	if got := readTestSnapshot(t, path); !reflect.DeepEqual(got, j.Snapshot()) {
		t.Fatalf("recovered write omitted in-memory state: %+v", got)
	}
}

func TestJournalReopensCorruptSnapshot(t *testing.T) {
	path := filepath.Join(t.TempDir(), "journal.json")
	if err := os.WriteFile(path, []byte(`{"current":{"started_ms":`), 0o600); err != nil {
		t.Fatal(err)
	}
	j := openTestJournal(t, path)
	if got := readTestSnapshot(t, path); got.Current == nil || got.Previous != nil || !reflect.DeepEqual(got, j.Snapshot()) {
		t.Fatalf("corrupt snapshot did not recover: %+v", got)
	}
}

func TestJournalBoundsEvents(t *testing.T) {
	path := filepath.Join(t.TempDir(), "journal.json")
	j := openTestJournal(t, path)
	j.Record("startup", "ok")
	for range maxEvents + 1 {
		j.Record("running", "ok")
	}
	j.BeginStop()
	j.Record("cleanup_started", "started")
	for range maxEvents + 1 {
		j.Record("cleanup", "ok")
	}
	j.Finish(errors.New("failure"))
	events := readTestSnapshot(t, path).Current.Events
	if len(events) != maxEvents || events[0].Kind != "startup" {
		t.Fatalf("unexpected bounded history: %+v", events)
	}
	for i, kind := range []string{"stop_requested", "cancel_orders", "order_finality", "positions", "cleanup_started"} {
		if got := events[startupEvents+i].Kind; got != kind {
			t.Fatalf("shutdown milestone %q missing at index %d, got %q", kind, startupEvents+i, got)
		}
	}
	if events[maxEvents-2].Kind != "error" || events[maxEvents-1].Kind != "stopped" {
		t.Fatalf("terminal evidence missing: %+v", events[maxEvents-2:])
	}
}

func TestJournalPersistsThroughProcessKill(t *testing.T) {
	const childPath = "BANBOT_TEST_LIFECYCLE_JOURNAL_CHILD_PATH"
	if path := os.Getenv(childPath); path != "" {
		j := openTestJournal(t, path)
		j.Record("ready", "ok")
		j.BeginStop()
		fmt.Println("journal ready")
		time.Sleep(time.Minute)
		t.Fatal("child was not killed")
	}
	path := filepath.Join(t.TempDir(), "journal.json")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestJournalPersistsThroughProcessKill$")
	cmd.Env = append(os.Environ(), childPath+"="+path)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	line, readErr := bufio.NewReader(stdout).ReadString('\n')
	if readErr != nil || line != "journal ready\n" {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		t.Fatalf("child did not record shutdown: %q, %v, %s", line, readErr, &stderr)
	}
	if contender := Open(path); contender != nil {
		contender.Finish(nil)
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		t.Fatal("journal lock did not exclude another process")
	}
	if err := cmd.Process.Kill(); err != nil {
		_ = cmd.Wait()
		t.Fatal(err)
	}
	_ = cmd.Wait()
	disk, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(disk, []byte(`"stopped_ms"`)) {
		t.Fatalf("interrupted snapshot includes a stop timestamp: %s", disk)
	}
	prior := readTestSnapshot(t, path).Current
	events := prior.Events
	if prior.StoppedMS != 0 || len(events) != 5 || events[0].Kind != "ready" || events[1].Kind != "stop_requested" || events[4].Kind != "positions" {
		t.Fatalf("shutdown transitions did not survive process kill: %+v", prior)
	}
	j := openTestJournal(t, path)
	if got := j.Snapshot().Previous; !reflect.DeepEqual(got, prior) {
		t.Fatalf("interrupted run was changed on recovery: %+v", got)
	}
}

func BenchmarkJournalRecord(b *testing.B) {
	b.Run("disabled", func(b *testing.B) {
		j := Open("")
		b.ReportAllocs()
		for b.Loop() {
			j.Record("transition", "ok")
		}
	})
	b.Run("opt_in", func(b *testing.B) {
		j := openTestJournal(b, filepath.Join(b.TempDir(), "journal.json"))
		b.ReportAllocs()
		for b.Loop() {
			j.Record("transition", "ok")
		}
	})
}
