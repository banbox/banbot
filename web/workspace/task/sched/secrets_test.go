package sched

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/banbox/banbot/orm/ormu"
	tasks "github.com/banbox/banbot/web/workspace/task"
	"go.uber.org/zap"
)

const secretsLocal = `database:
  url: postgres://bot:local-db-password@localhost/db
llm_models:
  m:
    api_key: local-model-key
venues:
  binance:
    proxy: http://user:proxy-password@127.0.0.1:1
`

const secretsSubmitted = `name: keep
database:
  url: postgres://bot:inline-db-password@localhost/db
  max_pool_size: 3
llm_models:
  m:
    api_key: inline-model-key
`

func secretsScheduler(t *testing.T) (*Scheduler, string) {
	t.Helper()
	dir := t.TempDir()
	return New(Deps{Ctx: context.Background(), Log: zap.NewNop,
		DataDir: func() string { return dir }, BacktestDir: func() string { return filepath.Join(dir, "backtest") },
		LocalConfig: func() ([]byte, error) { return []byte(secretsLocal), nil }}), dir
}

// A run reads the submitted credentials while this process holds them, else the local ones, from a private file
// that is gone when the run ends; the stored configuration never holds them.
func TestRunConfigRestoresCredentials(t *testing.T) {
	s, dir := secretsScheduler(t)
	stored := []byte("name: keep\ndatabase:\n  max_pool_size: 3\nllm_models:\n  m: {}\n")
	path := filepath.Join(dir, "backtest", "t1", "config.yml")
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, stored, 0600); err != nil {
		t.Fatal(err)
	}
	task := &ormu.Task{ID: 4, Args: "--out $backtest/t1 --no-default --config $backtest/t1/config.yml"}
	for _, c := range []struct {
		held        bool
		want, wrong string
	}{{true, "inline-db-password", "local-db-password"}, {false, "local-db-password", "inline-db-password"}} {
		if c.held {
			s.holdSecrets(task.ID, []byte(secretsSubmitted), stored)
		}
		run, cleanup, err := s.runTask(task)
		if err != nil {
			t.Fatal(err)
		}
		fields := strings.Fields(run.Args)
		private := filepath.Join(dir, strings.TrimPrefix(fields[len(fields)-1], "$"))
		data, err := os.ReadFile(private)
		if err != nil {
			t.Fatal(err)
		}
		if info, _ := os.Stat(private); info.Mode().Perm() != 0600 {
			t.Fatalf("mode %v", info.Mode())
		}
		if !strings.Contains(string(data), c.want) || strings.Contains(string(data), c.wrong) ||
			!strings.Contains(string(data), "max_pool_size: 3") || strings.Contains(string(data), "venues") {
			t.Fatalf("held=%v:\n%s", c.held, data)
		}
		cleanup()
		if _, err := os.Stat(private); !os.IsNotExist(err) || task.Args == run.Args {
			t.Fatalf("private file kept (%v) or stored args changed", err)
		}
	}
}

// Credentials left by earlier versions in rows and directories are removed once; running tasks keep theirs.
func TestScrubStoredSecrets(t *testing.T) {
	dir := t.TempDir()
	s := testScheduler(t, dir)
	leftover := func(path string) string {
		full := filepath.Join(dir, path, "config.yml")
		if err := os.MkdirAll(filepath.Dir(full), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, []byte(secretsSubmitted), 0600); err != nil {
			t.Fatal(err)
		}
		return full
	}
	failed := addTask(t, s, ormu.AddTaskParams{Mode: tasks.ModeBacktest, Path: "bad", Status: ormu.BtStatusFail, Config: secretsSubmitted})
	live := addTask(t, s, ormu.AddTaskParams{Mode: tasks.ModeBacktest, Path: "busy", Status: ormu.BtStatusRunning, Config: secretsSubmitted})
	cleaned := []string{leftover("backtest/bad"), leftover("backtest/bad/policy_1"), leftover("backtest/orphan"), leftover("optimize/run-1")}
	kept := leftover("backtest/busy")
	stale := filepath.Join(dir, runConfigDir, "99-x.yml")
	if err := os.MkdirAll(filepath.Dir(stale), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(stale, []byte(secretsSubmitted), 0600); err != nil {
		t.Fatal(err)
	}
	first := map[string]string{}
	for pass := range 2 {
		if err := s.ScrubStoredSecrets(); err != nil {
			t.Fatal(err)
		}
		for _, path := range cleaned {
			data, err := os.ReadFile(path)
			if err != nil || strings.Contains(string(data), "inline-") || !strings.Contains(string(data), "max_pool_size: 3") {
				t.Fatalf("%s not scrubbed (%v):\n%s", path, err, data)
			}
			if pass == 0 {
				first[path] = string(data)
			} else if first[path] != string(data) {
				t.Fatalf("%s changed again", path)
			}
		}
	}
	qu, conn, connErr := s.deps.Conn()
	if connErr != nil {
		t.Fatal(connErr)
	}
	defer conn.Close()
	for id, secret := range map[int64]bool{failed.ID: false, live.ID: true} {
		row, err := qu.GetTask(context.Background(), id)
		if err != nil || strings.Contains(row.Config, "inline-") != secret {
			t.Fatalf("row %d (%v): %s", id, err, row.Config)
		}
	}
	if data, _ := os.ReadFile(kept); !strings.Contains(string(data), "inline-") {
		t.Fatal("configuration of a running task was rewritten")
	}
	if _, err := os.Stat(stale); !os.IsNotExist(err) {
		t.Fatalf("stale run config kept: %v", err)
	}
}
