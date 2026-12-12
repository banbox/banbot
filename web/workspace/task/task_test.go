package task

import (
	"os"
	"strings"
	"testing"

	"github.com/banbox/banbot/orm/ormu"
)

func TestSafeTextMasksSecrets(t *testing.T) {
	got := SafeText("dial postgres://user:pw@host/db token=abc123 api_key: \"k\" ok")
	for _, leaked := range []string{"user:pw", "abc123", `"k"`} {
		if strings.Contains(got, leaked) {
			t.Fatalf("%q leaked in %q", leaked, got)
		}
	}
	if !strings.Contains(got, "ok") {
		t.Fatalf("plain text lost: %q", got)
	}
}

func TestLogTailDropsPartialFirstLine(t *testing.T) {
	raw := "secret-tail-line\n" + strings.Repeat("x", LogLimit)
	got, partial := LogTail(raw, false)
	if !partial || strings.Contains(got, "secret-tail-line") || len(got) > LogLimit {
		t.Fatalf("partial=%v len=%d", partial, len(got))
	}
}

func TestReadLogSkipsNonRegularAndRedacts(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(dir+"/out.log", []byte("password=hunter2\nline\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(dir+"/sub", 0o700); err != nil {
		t.Fatal(err)
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	got, partial := ReadLog(root, "out.log")
	if partial || strings.Contains(got, "hunter2") || !strings.Contains(got, "line") {
		t.Fatalf("log = %q partial=%v", got, partial)
	}
	if got, _ := ReadLog(root, "sub"); got != "" {
		t.Fatalf("directory read as log: %q", got)
	}
}

func TestLifecycleAndFailure(t *testing.T) {
	for status, want := range map[int64]string{ormu.BtStatusInit: "queued", ormu.BtStatusRunning: "running",
		ormu.BtStatusDone: "succeeded", ormu.BtStatusFail: "failed", StatusCancelled: "cancelled", StatusInterrupted: "interrupted", 99: "unknown"} {
		if got, _ := Lifecycle(status); got != want {
			t.Errorf("status %d = %s, want %s", status, got, want)
		}
	}
	failed := &ormu.Task{Status: ormu.BtStatusFail, Info: `{"info":"boom token=zz","run":{"errors":["bad"]}}`}
	if got := Failure(failed); strings.Contains(got, "zz") || !strings.Contains(got, "bad") {
		t.Fatalf("failure = %q", got)
	}
	if Failure(&ormu.Task{Status: ormu.BtStatusDone, Info: "x"}) != "" {
		t.Fatal("finished task reported a failure")
	}
}
