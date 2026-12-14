package engine

import (
	"context"

	"github.com/banbox/banbot/strat"

	"github.com/banbox/banbot/market/calendar"
	"github.com/banbox/banbot/orm/fin"
	"github.com/banbox/banbot/series"
	"github.com/banbox/banexg/errs"
	utils2 "github.com/banbox/banexg/utils"
)

// SetFinLoader replaces how the State reads fundamentals timelines. The default reads the storage of the
// State's catalog.
func (s *State) SetFinLoader(load series.FinLoadFunc) {
	if s != nil {
		s.fin.SetLoader(load)
	}
}

// SetFinSync installs the hook that downloads missing fundamentals before the State loads the timelines of
// instruments it did not read before (data.InstallFundamentals).
func (s *State) SetFinSync(sync series.FinSyncFunc) {
	if s != nil {
		s.fin.SetSync(sync)
	}
}

// HasFinSync reports whether a sync hook is installed.
func (s *State) HasFinSync() bool { return s != nil && s.fin.HasSync() }

// LoadJobFundamentals loads the fundamentals of a run before its first event: the views the jobs declared are
// read into the State of each job (LoadFundamentals) for the window that starts at the warm-up of the jobs
// before startMS and ends at endMS. A live State has no upper bound, whatever endMS says. Jobs without
// fundamentals subscriptions cost one OnDataSubs call each.
func LoadJobFundamentals(ctx context.Context, jobs []*strat.StratJob, startMS, endMS int64) *errs.Error {
	byState := make(map[*State][]*strat.StratJob)
	var states []*State
	for _, job := range jobs {
		if job == nil || jobStateOf(job) == nil || job.Strat == nil || job.Strat.OnDataSubs == nil {
			continue
		}
		if byState[jobStateOf(job)] == nil {
			states = append(states, jobStateOf(job))
		}
		byState[jobStateOf(job)] = append(byState[jobStateOf(job)], job)
	}
	for _, state := range states {
		if err := loadStateFundamentals(ctx, state, byState[state], startMS, endMS); err != nil {
			return err
		}
	}
	return nil
}

// loadStateFundamentals loads the fundamentals of the jobs of one state for the window that starts at their warm-up.
func loadStateFundamentals(ctx context.Context, state *State, jobs []*strat.StratJob, startMS, endMS int64) *errs.Error {
	fromMS, toMS := startMS, endMS
	if state.Core == nil || !state.Core.IsBacktest() {
		toMS = 0
	}
	for _, job := range jobs {
		secs, err := utils2.TFToSecSafe(job.TimeFrame)
		if err != nil || secs <= 0 || job.Strat.WarmupNum <= 0 || startMS <= 0 {
			continue
		}
		var cal *calendar.Calendar
		if job.Ins != nil {
			cal = job.Ins.Calendar()
		}
		fromMS = min(fromMS, cal.Bind(int64(secs)*1000).Back(startMS, job.Strat.WarmupNum))
	}
	return state.LoadFundamentals(ctx, jobs, fromMS, toMS)
}

// LoadFundamentals loads the timelines of every fundamentals view the jobs declared, for a run that asks about
// times in [fromMS, toMS] (toMS 0 = no upper bound: live). It is the batch form of what a job does on its first
// event: one query per statement view for all instruments. Timelines that are already loaded are kept.
func (s *State) LoadFundamentals(ctx context.Context, jobs []*strat.StratJob, fromMS, toMS int64) *errs.Error {
	if s == nil {
		return nil
	}
	var subs []*strat.DataSub
	for _, job := range jobs {
		subs = append(subs, strat.CollectFinSubs(job)...)
	}
	return s.fin.Ensure(ctx, s.Symbols, subs, fromMS, toMS, true)
}

// RefreshFundamentals reads the loaded statement views again and swaps in the timelines that gained rows; it
// returns how many changed. Live calls it after a sync wrote rows and on a timer. Jobs pick a new timeline up
// at their next event and re-seek to that event's time, so a view never shows a report published after the
// event it is read at. Nothing is swapped when a read fails.
func (s *State) RefreshFundamentals(ctx context.Context) (int, *errs.Error) {
	if s == nil {
		return 0, nil
	}
	return s.fin.Refresh(ctx, s.Symbols)
}

// FinTimeline returns the loaded timeline of a statement view of an instrument, nil when it is not loaded.
func (s *State) FinTimeline(source string, sid int32) *fin.FinTimeline {
	if s == nil {
		return nil
	}
	return s.fin.Timeline(strat.FinKey{Source: source, Sid: sid})
}

// FinDemands lists the instruments whose fundamentals the State loaded, with the statements read for each: what
// a scheduled sync has to keep up to date.
func (s *State) FinDemands() []series.FinDemand {
	if s == nil {
		return nil
	}
	return s.fin.Demands()
}
