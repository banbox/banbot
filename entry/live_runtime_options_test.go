package entry

import (
	"context"
	"testing"

	"github.com/banbox/banbot/config"
	datasource "github.com/banbox/banbot/data/source"
)

// The dashboard reports the start time of a robot, so live runtimes must record it.
func TestLiveRuntimeOptionsRecordStartTime(t *testing.T) {
	cfg := &config.Config{Env: "dry_run"}
	opts := (&explicitEntrySession{}).liveRuntimeOptions(context.Background(), config.NewSpec(cfg), cfg, nil, nil, datasource.SubscriptionPlanOptions{})
	if opts.StartAt <= 0 {
		t.Fatalf("StartAt = %d, want the wall clock", opts.StartAt)
	}
}
