package pkg

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/banbox/banbot/web/workspace/fail"
)

type journalStub struct{ finished chan Outcome }

func (j journalStub) Start(context.Context, Request, string) int64 { return 7 }
func (j journalStub) Finish(_ int64, _ Request, _ string, outcome Outcome, _ string) {
	j.finished <- outcome
}

func newTestService(t *testing.T) (*Service, string, journalStub) {
	t.Helper()
	dir := t.TempDir()
	var building atomic.Bool
	journal := journalStub{finished: make(chan Outcome, 4)}
	s := &Service{Deps: Deps{
		DataDir:      func() string { return dir },
		MergedConfig: func() (string, error) { return packageTestConfig, nil },
		BeginBuild:   func() bool { return building.CompareAndSwap(false, true) },
		FinishBuild:  func() { building.Store(false) },
		Broadcast:    func() {},
		Journal:      journal,
	}}
	t.Cleanup(s.Wait)
	return s, dir, journal
}

func waitState(t *testing.T, s *Service, id, state string) Status {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		if st, err := s.Status(id); err == nil && st.State == state {
			return st
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("task %s never reached %s", id, state)
	return Status{}
}

func TestServiceBuildCancelAndJournal(t *testing.T) {
	s, dir, journal := newTestService(t)
	started, release := make(chan struct{}), make(chan struct{})
	s.Build = func(ctx context.Context, goos, goarch, out string) (string, error) {
		close(started)
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-release:
			return "", os.WriteFile(out, []byte("x"), 0o755)
		}
	}
	req := Request{OS: "linux", Arch: "amd64"}
	if err := req.Normalize(); err != nil {
		t.Fatal(err)
	}
	out, err := s.Create(req)
	if err != nil {
		t.Fatal(err)
	}
	<-started
	// one build at a time, shared with the strategy compile
	var failure *fail.Error
	if _, err := s.Create(req); !errors.As(err, &failure) || failure.Status != 409 {
		t.Fatalf("second build must be refused with 409: %v", err)
	}
	if _, _, _, err := s.File(out.TaskID); err == nil {
		t.Fatal("a building task must not be downloadable")
	}
	if _, err := s.Cancel(out.TaskID); err != nil {
		t.Fatal(err)
	}
	if st := waitState(t, s, out.TaskID, "failed"); st.Error != "cancelled" {
		t.Fatalf("unexpected error %q", st.Error)
	}
	if outcome := <-journal.finished; outcome != Cancelled {
		t.Fatalf("journal outcome = %v", outcome)
	}
	if _, err := s.Cancel(out.TaskID); !errors.As(err, &failure) || failure.Status != 409 {
		t.Fatalf("cancelling a finished task: %v", err)
	}
	// the slot is free again and a build finishes with a downloadable zip
	s.Build = func(_ context.Context, _, _, out string) (string, error) {
		return "", os.WriteFile(out, []byte("bin"), 0o755)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		if out, err = s.Create(req); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("build slot never released: %v", err)
		}
		time.Sleep(10 * time.Millisecond)
	}
	st := waitState(t, s, out.TaskID, "ready")
	path, _, size, err := s.File(out.TaskID)
	if err != nil || filepath.Dir(path) != filepath.Join(dir, DirName) || size != st.Size {
		t.Fatalf("file = %q %d %v", path, size, err)
	}
	if outcome := <-journal.finished; outcome != Done {
		t.Fatalf("journal outcome = %v", outcome)
	}
}

func TestServiceFileRefusesEscapedPaths(t *testing.T) {
	s, dir, _ := newTestService(t)
	if err := os.WriteFile(filepath.Join(dir, "secret.zip"), []byte("top secret"), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"../secret", "../../secret.zip", "", "abcdefghijklmnopqrstuvwxyz", "ABCDEFGHIJKLMNOPQRSTUVWXYZ", strings.Repeat("a", 200)} {
		if _, _, _, err := s.File(id); err == nil {
			t.Fatalf("id %q served", id)
		}
		if _, err := s.Status(id); err == nil {
			t.Fatalf("status of id %q", id)
		}
	}
	// a task whose stored path escaped the package directory is still refused
	s.add(&task{id: "abcdefghijklmnopqrstuvwxyz", created: time.Now(), path: filepath.Join(dir, "secret.zip"),
		status: Status{State: "ready", FileName: "x.zip"}})
	if _, _, _, err := s.File("abcdefghijklmnopqrstuvwxyz"); err == nil {
		t.Fatal("escaped path served")
	}
}

func TestServiceCleanRemovesOldFiles(t *testing.T) {
	s, dir, _ := newTestService(t)
	pkgDir := filepath.Join(dir, DirName)
	if err := os.MkdirAll(filepath.Join(pkgDir, ".work-old"), 0o700); err != nil {
		t.Fatal(err)
	}
	old, fresh := filepath.Join(pkgDir, "old.zip"), filepath.Join(pkgDir, "fresh.zip")
	for _, p := range []string{old, fresh} {
		if err := os.WriteFile(p, []byte("z"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	past := time.Now().Add(-25 * time.Hour)
	for _, p := range []string{old, filepath.Join(pkgDir, ".work-old")} {
		if err := os.Chtimes(p, past, past); err != nil {
			t.Fatal(err)
		}
	}
	s.Clean()
	if _, err := os.Stat(old); !os.IsNotExist(err) {
		t.Fatal("old package must be removed")
	}
	if _, err := os.Stat(filepath.Join(pkgDir, ".work-old")); !os.IsNotExist(err) {
		t.Fatal("old work dir must be removed")
	}
	if _, err := os.Stat(fresh); err != nil {
		t.Fatal("fresh package must stay")
	}
}
