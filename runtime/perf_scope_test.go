package runtime

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
)

// A live run writes its scores to its own file and leaves the data directory's strat_perfs.yml alone.
func TestPerfUpdateWritesScopedFile(t *testing.T) {
	f, _ := hubPerfFixture(t, true)
	dir := t.TempDir()
	// the fixture has no data directory
	f.rt.Env.Config = config.WrapSpec(f.rt.Env.Config.View(), dir)
	shared := filepath.Join(dir, core.PerfFileName)
	const legacy = "other:\n    perf:\n        1_1m: 6|1.5|1.25\n"
	if err := os.WriteFile(shared, []byte(legacy), 0o600); err != nil {
		t.Fatal(err)
	}
	hubPerfClose(t, f, "a", 110)
	tracker := lookupPerfTracker(f.rt)
	if tracker == nil || !tracker.flush(5*time.Second) {
		t.Fatal("perf tracker missing or not drained")
	}
	scope := perfScope(f.rt.BizDeps())
	if scope.Account == "" || scope.Env == "" {
		t.Fatalf("scope: %+v", scope)
	}
	if _, err := os.Stat(scope.Path(dir)); err != nil {
		t.Fatalf("scoped scores not written: %v", err)
	}
	if data, err := os.ReadFile(shared); err != nil || string(data) != legacy {
		t.Fatalf("shared file changed: %v\n%s", err, data)
	}
}
