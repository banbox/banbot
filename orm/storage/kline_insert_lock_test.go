package storage_test

import (
	"context"
	"os"
	"os/exec"
	"strconv"
	"testing"
	"time"

	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/orm/storage/storagetest"
)

func TestKlineInsertFileLockHelper(t *testing.T) {
	q := storagetest.TestQueries(t, nil, false)
	root := os.Getenv(ormtest.KlineLockHelperRoot)
	if root == "" {
		t.Skip("subprocess helper")
	}
	tf := os.Getenv(ormtest.KlineLockHelperTF)
	want, err := strconv.ParseBool(os.Getenv(ormtest.KlineLockHelperWant))
	if err != nil {
		t.Fatal(err)
	}
	ts := time.Unix(1_700_000_000, 123_456_000).UTC()
	claimed, err := q.AcquireInsertFileLock(root, 42, tf, ts)
	if err != nil {
		t.Fatal(err)
	}
	if claimed != want {
		t.Fatalf("claim mismatch: want=%v got=%v", want, claimed)
	}
	if claimed && os.Getenv(ormtest.KlineLockHelperCrash) == "1" {
		return
	}
	if claimed {
		if err := q.ReleaseInsertFileLock(root, 42, tf, ts); err != nil {
			t.Fatal(err)
		}
	}
}

func TestKlineInsertFileLockReleasedOnProcessExit(t *testing.T) {
	q := storagetest.TestQueries(t, nil, false)
	root := t.TempDir()
	cmd := exec.Command(os.Args[0], "-test.run=^TestKlineInsertFileLockHelper$")
	cmd.Env = append(os.Environ(),
		ormtest.KlineLockHelperRoot+"="+root,
		ormtest.KlineLockHelperTF+"=15m",
		ormtest.KlineLockHelperWant+"=true",
		ormtest.KlineLockHelperCrash+"=1",
	)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("crash helper failed: %v\n%s", err, out)
	}
	ts := time.Unix(1_700_000_000, 123_456_000).UTC()
	claimed, err := q.AcquireInsertFileLock(root, 42, "15m", ts)
	if err != nil || !claimed {
		t.Fatalf("claim after process exit failed: claimed=%v err=%v", claimed, err)
	}
	if err := q.ReleaseInsertFileLock(root, 42, "15m", ts); err != nil {
		t.Fatal(err)
	}
}

func TestKlineInsertFileLockAcrossProcesses(t *testing.T) {
	q := storagetest.TestQueries(t, nil, false)
	root := t.TempDir()
	ts := time.Unix(1_700_000_000, 123_456_000).UTC()
	claimed, err := q.AcquireInsertFileLock(root, 42, "15m", ts)
	if err != nil || !claimed {
		t.Fatalf("parent claim failed: claimed=%v err=%v", claimed, err)
	}

	runHelper := func(tf string, want bool) {
		t.Helper()
		cmd := exec.Command(os.Args[0], "-test.run=^TestKlineInsertFileLockHelper$")
		cmd.Env = append(os.Environ(),
			ormtest.KlineLockHelperRoot+"="+root,
			ormtest.KlineLockHelperTF+"="+tf,
			ormtest.KlineLockHelperWant+"="+strconv.FormatBool(want),
		)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("helper failed: %v\n%s", err, out)
		}
	}

	runHelper("15m", false)
	runHelper("30m", true)
	if err := q.ReleaseInsertFileLock(root, 42, "15m", ts); err != nil {
		t.Fatal(err)
	}
	runHelper("15m", true)
}

func TestWaitForKlineInsertCompletionPollsUntilCovered(t *testing.T) {
	checks := 0
	complete, err := storage.WaitForKlineInsertCompletion(context.Background(), time.Millisecond, time.Millisecond,
		func() (bool, error) {
			checks++
			return checks >= 3, nil
		},
		func() (bool, error) { return true, nil })
	if err != nil {
		t.Fatal(err)
	}
	if !complete || checks != 3 {
		t.Fatalf("expected coverage after three checks: complete=%v checks=%d", complete, checks)
	}
}

func TestWaitForKlineInsertCompletionRetriesAfterInactiveGrace(t *testing.T) {
	complete, err := storage.WaitForKlineInsertCompletion(context.Background(), time.Millisecond, time.Millisecond,
		func() (bool, error) { return false, nil },
		func() (bool, error) { return false, nil })
	if err != nil {
		t.Fatal(err)
	}
	if complete {
		t.Fatal("inactive incomplete owner should return for a new claim attempt")
	}
}
