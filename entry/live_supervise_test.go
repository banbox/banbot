package entry

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/banbox/banbot/config"
	exacct "github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/internal/botlease"
)

// superviseEnv is an embedded live run of account "a" whose ledger holds `lots` open positions.
func superviseEnv(t *testing.T, lots int) *LiveEnv {
	t.Helper()
	dir := t.TempDir()
	ledgerDir := filepath.Join(dir, "execution", "ledgers", "live", "s", pathSegment("a"))
	if err := os.MkdirAll(ledgerDir, 0o700); err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open("sqlite", filepath.Join(ledgerDir, "ledger.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec("CREATE TABLE exec_lot(quantity INTEGER NOT NULL)"); err != nil {
		t.Fatal(err)
	}
	for range lots {
		if _, err := db.Exec("INSERT INTO exec_lot VALUES(1)"); err != nil {
			t.Fatal(err)
		}
	}
	return &LiveEnv{Spec: config.NewSpecWithDirs(&config.Config{}, dir, ""), Plan: EnginePlan{Accounts: []string{"a"}}}
}

func fastStartRetry(t *testing.T) {
	first, most, budget := startRetryFirst, startRetryMax, startOutageBudget
	startRetryFirst, startRetryMax, startOutageBudget = time.Millisecond, 2*time.Millisecond, 100*time.Millisecond
	t.Cleanup(func() { startRetryFirst, startRetryMax, startOutageBudget = first, most, budget })
}

func TestStartOutageWithOpenPositionsIsRetried(t *testing.T) {
	fastStartRetry(t)
	calls := 0
	err := runSupervised(context.Background(), superviseEnv(t, 2), func(context.Context, *LiveEnv) error {
		if calls++; calls < 4 {
			return exacct.ErrHubRequestFailed
		}
		return nil
	})
	if err != nil || calls != 4 {
		t.Fatalf("calls %d, err %v", calls, err)
	}
}

func TestStartOutageGivesUpAsUnmanaged(t *testing.T) {
	fastStartRetry(t)
	calls := 0
	err := runSupervised(context.Background(), superviseEnv(t, 1), func(context.Context, *LiveEnv) error {
		calls++
		return exacct.ErrHubRequestFailed
	})
	var unmanaged *exacct.UnmanagedPositionsError
	if calls < 2 || !errors.As(err, &unmanaged) || unmanaged.Positions != 1 || !errors.Is(err, exacct.ErrHubRequestFailed) {
		t.Fatalf("calls %d, err %v", calls, err)
	}
}

func TestStartFailureWithoutRetry(t *testing.T) {
	fastStartRetry(t)
	for name, test := range map[string]struct {
		lots int
		err  error
	}{
		"nothing to watch":  {0, exacct.ErrHubRequestFailed},
		"a permanent error": {1, errors.New("bad configuration")},
	} {
		t.Run(name, func(t *testing.T) {
			calls := 0
			err := runSupervised(context.Background(), superviseEnv(t, test.lots), func(context.Context, *LiveEnv) error {
				calls++
				return test.err
			})
			if calls != 1 || !errors.Is(err, test.err) {
				t.Fatalf("calls %d, err %v", calls, err)
			}
		})
	}
}

type leaseClock struct{ now time.Time }

func (c leaseClock) Wall() time.Time     { return c.now }
func (c leaseClock) Mono() time.Duration { return 0 }

func TestSupersededRunStops(t *testing.T) {
	now := time.Now()
	path := filepath.Join(t.TempDir(), "lease.json")
	write := func(epoch string) {
		t.Helper()
		if err := os.WriteFile(path, []byte(`{"epoch":`+epoch+`,"expires_at_ms":99999999999999}`), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	env := superviseEnv(t, 3)

	// superseded before the start: nothing runs
	write("8")
	env.lease = botlease.New(path, 7, leaseClock{now})
	err := runSupervised(context.Background(), env, func(context.Context, *LiveEnv) error {
		t.Fatal("a superseded run started")
		return nil
	})
	if !errors.Is(err, botlease.ErrSuperseded) {
		t.Fatal(err)
	}

	// superseded while trading with open positions: the run ends, without claiming the positions as unmanaged
	write("7")
	env.lease = botlease.New(path, 7, nil)
	err = runSupervised(context.Background(), env, func(ctx context.Context, _ *LiveEnv) error {
		write("8")
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(10 * time.Second):
			return errors.New("the superseded run went on")
		}
	})
	var unmanaged *exacct.UnmanagedPositionsError
	if !errors.Is(err, botlease.ErrSuperseded) || errors.As(err, &unmanaged) {
		t.Fatal(err)
	}
}
