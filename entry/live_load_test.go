package entry

import (
	"context"
	"testing"
	"time"

	"github.com/banbox/banbot/config"
)

// A live configuration (`trade`, `hub`) needs no time range: it starts at the wall clock. The database is
// unreachable, so a run that gets past the configuration load fails on the database, never on time_range_required.
const liveNoRangeYAML = `env: dry_run
base_currency: USDT
database: {url: 'postgresql://u:p@127.0.0.1:1/x', db_type: postgres, auto_create: false}
markets:
  crypto: {venue: binance, type: linear, quote: USDT}
pairs: [ETH]
run_policy:
  - {name: ma:demo, run_timeframes: [1h]}
`

func hasTimeRangeIssue(err error) bool {
	for _, issue := range config.IssuesOf(err) {
		if issue.Code == config.CodeTimeRangeRequired {
			return true
		}
	}
	return false
}

func TestLiveStartupNeedsNoTimeRange(t *testing.T) {
	load := config.LoadOptions{ConfigData: liveNoRangeYAML, NoDefault: true, DataDir: t.TempDir(), Env: config.EnvExpandAll()}
	if _, err := config.LoadSpec(&load, false); err == nil || !hasTimeRangeIssue(err) {
		t.Fatalf("the replay load must demand time_start, got %v", err)
	}
	live := LiveLoadOptions(load)
	if _, err := config.LoadSpec(&live, false); err != nil {
		t.Fatalf("the live load must not demand time_start: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	opts := RunOptions{Process: Process{Load: load}}
	if err := Trade(ctx, opts, TradeOptions{}, nil); hasTimeRangeIssue(err) {
		t.Fatalf("trade refused a configuration without time_start: %v", err)
	}
	if err := RunTradeWith(opts, nil); hasTimeRangeIssue(err) {
		t.Fatalf("RunTrade refused a configuration without time_start: %v", err)
	}
	if err := RunHub(opts.Process, ""); hasTimeRangeIssue(err) {
		t.Fatalf("hub refused a configuration without time_start: %v", err)
	}
	// a replay still needs the range
	if err := Trade(ctx, opts, TradeOptions{DryRun: true}, nil); err == nil {
		t.Fatal("trade --dry-run without a factor policy must fail")
	}
}
