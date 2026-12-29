package report

import (
	"encoding/json"
	"math"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/opt"
	"github.com/banbox/banbot/orm/ormu"
	workspacetask "github.com/banbox/banbot/web/workspace/task"
)

// progressBasis says what the progress number of a backtest measures; it is not a bar count, so no time remaining
// is derived from it.
const progressBasis = "weighted pipeline stages (setup, download, warm-up, replay of simulated time), not a bar count; no ETA"

// ProgressOf reports the run progress of a running task, or the duration of a finished one. startedMS is when it
// began running (0 = unknown), nowMS the clock. nil when nothing is known, such as for a queued task.
func ProgressOf(task *ormu.Task, startedMS, nowMS int64) *workspacetask.RunProgress {
	out := &workspacetask.RunProgress{}
	switch task.Status {
	case ormu.BtStatusRunning:
		if startedMS > 0 && nowMS >= startedMS {
			elapsed := nowMS - startedMS
			out.ElapsedMS = &elapsed
		}
		if task.Mode != "backtest" {
			break
		}
		out.Basis = progressBasis
		if !replaysOneTimeSeries(task) {
			break
		}
		out.Phase = "preparing"
		fraction, ok := opt.BacktestReplayFraction(task.Progress)
		if !ok {
			break
		}
		out.Phase = "replaying"
		pct := math.Round(fraction*1000) / 10
		out.ReplayPct = &pct
		if task.StartAt > 0 && task.StopAt > task.StartAt {
			ms := task.StartAt + int64(fraction*float64(task.StopAt-task.StartAt))
			out.SimulatedDate = time.UnixMilli(ms).UTC().Format("2006-01-02")
		}
	case ormu.BtStatusDone:
		var info struct {
			RunDurationMS *int64 `json:"runDurationMS"`
		}
		if json.Unmarshal([]byte(task.Info), &info) == nil {
			out.ElapsedMS = info.RunDurationMS
		}
	}
	if out.ElapsedMS == nil && out.Basis == "" {
		return nil
	}
	return out
}

// replaysOneTimeSeries reports a single-report, time-series-only backtest: only its progress maps to simulated time.
func replaysOneTimeSeries(task *ormu.Task) bool {
	if Separate(task) {
		return false
	}
	spec, _, err := config.ParseStored([]byte(task.Config), "task", config.EnvDisabled())
	if err != nil {
		return false
	}
	engines := spec.View().Engines()
	return len(engines) == 1 && engines[0] == config.EngineTimeSeries
}
