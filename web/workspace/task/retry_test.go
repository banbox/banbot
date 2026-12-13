package task

import "testing"

func TestRetrySuggestion(t *testing.T) {
	cases := []struct {
		mode, stage, action, tool string
	}{
		{ModeBacktest, "queued", "poll", "get_task"},
		{ModeBacktest, "interrupted", "rerun", "rerun_backtest"},
		{ModeBacktest, "failed", "resubmit", "submit_backtest"},
		{ModeOptimize, "cancelled", "resubmit", "submit_optimize"},
		{ModeDownload, "interrupted", "resubmit", "submit_data_download"},
	}
	for _, c := range cases {
		got := Retry(c.mode, c.stage)
		if got == nil || got.Action != c.action || got.Tool != c.tool {
			t.Fatalf("Retry(%s, %s) = %+v", c.mode, c.stage, got)
		}
	}
	if Retry(ModeBacktest, "done") != nil {
		t.Fatal("finished tasks have no suggestion")
	}
}
