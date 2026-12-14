package research

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"

	"github.com/banbox/banbot/pkg/stats"

	"github.com/banbox/banexg/utils"
)

type BarKey struct {
	SID       int64  `json:"sid"`
	OpenMS    int64  `json:"open_ms"`
	Timeframe string `json:"timeframe"`
}

type ExecutionBar struct {
	BarKey
	Low  float64 `json:"low"`
	High float64 `json:"high"`
}

type BarSource func(context.Context, BarKey, int64) (*ExecutionBar, error)

type ExecutionEvidence struct {
	SchemaVersion      int            `json:"schema_version"`
	Trial              string         `json:"trial"`
	SignalsSHA         string         `json:"signals_sha256"`
	Bars               []ExecutionBar `json:"bars"`
	Fills              int            `json:"fills"`
	Terminal           int            `json:"terminal"`
	OutsideWindow      int            `json:"outside_window"`
	OutsideRange       int            `json:"outside_physical_range"`
	MissingBar         int            `json:"missing_bar"`
	Coarse             int            `json:"coarse_only"`
	WithoutSignal      int            `json:"entry_without_signal"`
	BeforeSignal       int            `json:"entry_before_signal"`
	PhysicalTimeframes map[string]int `json:"physical_timeframes"`
}

// signalID keys an accepted entry signal by symbol/strategy/account/direction/order.
type signalID struct {
	symbol, strategy, account, direction string
	order                                string
}

func signalKey(e signalEvent, id string) signalID {
	return signalID{e.Symbol, e.Strategy, e.Account, e.Direction, id}
}

// execution cross-checks each recorded fill against its entry signal and the physical bar range:
// saved evidence -> symbol IDs -> accepted entries -> per-fill checks.
func (r *Run) execution(ctx context.Context, rec TrialRecord, trial auditedTrial, source BarSource) (*ExecutionEvidence, error) {
	result := &ExecutionEvidence{SchemaVersion: 2, Trial: rec.ID, SignalsSHA: trial.audit.SignalsSHA, Bars: []ExecutionBar{}, PhysicalTimeframes: make(map[string]int)}
	index := make(map[BarKey]*ExecutionBar)
	if source == nil {
		var err error
		if index, err = r.savedExecutionBars(rec, trial); err != nil {
			return nil, err
		}
	}
	sids, err := executionSymbolIDs(trial)
	if err != nil {
		return nil, err
	}
	entries := acceptedEntries(trial.events)
	used := make(map[BarKey]bool)
	for _, event := range trial.events {
		if event.Kind != "fill" {
			continue
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		result.Fills++
		if event.Action == "exit" && event.Reason == "bot_stop" && event.At >= rec.Task.End && event.At <= rec.Task.End+trial.latencyMS {
			result.Terminal++
			continue
		}
		if event.Action == "entry" {
			missing, before := len(event.OrderIDs) == 0, false
			for _, id := range event.OrderIDs {
				at := entries[signalKey(event, id)]
				missing, before = missing || at == 0, before || at > event.At
			}
			if missing {
				result.WithoutSignal++
			} else if before {
				result.BeforeSignal++
			}
		}
		if event.At < rec.Task.Start || event.At >= rec.Task.End {
			result.OutsideWindow++
			continue
		}
		check := false
		if sid := sids[event.Symbol]; sid > 0 {
			if check, err = matchFillBar(ctx, event, sid, trial.audit.Slippage, index, used, source, result); err != nil {
				return nil, err
			}
		}
		if !check {
			result.MissingBar++
		}
	}
	if source == nil && len(index) != len(used) {
		return nil, fmt.Errorf("execution evidence contains unreferenced bars")
	}
	return result, nil
}

// savedExecutionBars loads the persisted evidence bars (none when the file does not exist yet).
func (r *Run) savedExecutionBars(rec TrialRecord, trial auditedTrial) (map[BarKey]*ExecutionBar, error) {
	index := make(map[BarKey]*ExecutionBar)
	var saved ExecutionEvidence
	if err := r.readJSON("execution-evidence.json", &saved); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return index, nil
		}
		return nil, err
	}
	if saved.SchemaVersion != 2 || saved.Trial != rec.ID || saved.SignalsSHA != trial.audit.SignalsSHA {
		return nil, fmt.Errorf("execution evidence is stale")
	}
	for _, bar := range saved.Bars {
		if index[bar.BarKey] != nil {
			return nil, fmt.Errorf("duplicate execution evidence bar")
		}
		index[bar.BarKey] = &bar
	}
	return index, nil
}

// executionSymbolIDs maps order symbols to their numeric IDs from the optional sid column.
func executionSymbolIDs(trial auditedTrial) (map[string]int64, error) {
	sids := make(map[string]int64)
	pos, ok := trial.columns["sid"]
	if !ok {
		return sids, nil
	}
	for _, row := range trial.orders {
		sid, err := strconv.ParseInt(row[pos], 10, 64)
		sym := row[trial.columns["symbol"]]
		if err != nil || sid <= 0 || (sids[sym] != 0 && sids[sym] != sid) {
			return nil, fmt.Errorf("invalid symbol ID in execution evidence")
		}
		sids[sym] = sid
	}
	return sids, nil
}

// acceptedEntries is the earliest accepted entry-signal time per order.
func acceptedEntries(events []signalEvent) map[signalID]int64 {
	entries := make(map[signalID]int64)
	for _, event := range events {
		if event.Kind == "signal" && event.Action == "entry" && event.Status == "accepted" {
			for _, id := range event.OrderIDs {
				k := signalKey(event, id)
				if entries[k] == 0 || event.At < entries[k] {
					entries[k] = event.At
				}
			}
		}
	}
	return entries
}

// slippageBounds widens a bar's range by the configured slippage on the adverse side of the fill.
func slippageBounds(low, high, slippageBPS float64, adverseHigh bool) (float64, float64) {
	if adverseHigh {
		return low, high * (1 + slippageBPS/10000)
	}
	return low * (1 - slippageBPS/10000), high
}

// matchFillBar finds the finest physical bar covering the fill, checks the fill price against it and
// records it; found is false when no bar is available.
func matchFillBar(ctx context.Context, event signalEvent, sid int64, slippageBPS float64, index map[BarKey]*ExecutionBar,
	used map[BarKey]bool, source BarSource, result *ExecutionEvidence) (bool, error) {
	for _, tf := range []string{"1m", "5m", "15m", "1h"} {
		seconds, _ := utils.TFToSecSafe(tf)
		step := int64(seconds) * 1000
		key := BarKey{sid, event.At / step * step, tf}
		bar, found := index[key]
		if !found && source != nil {
			var err error
			bar, err = source(ctx, key, step)
			if err != nil {
				return false, err
			}
			index[key] = bar
		}
		if bar == nil {
			continue
		}
		if bar.BarKey != key || !stats.IsFinite(bar.Low) || !stats.IsFinite(bar.High) || bar.Low <= 0 || bar.High < bar.Low {
			return false, fmt.Errorf("invalid execution evidence bar")
		}
		if !used[key] {
			used[key] = true
			result.Bars = append(result.Bars, *bar)
		}
		low, high := slippageBounds(bar.Low, bar.High, slippageBPS, (event.Action == "entry") == (event.Direction == "long"))
		if !stats.IsFinite(event.Price) || event.Price < low-1e-8 || event.Price > high+1e-8 {
			result.OutsideRange++
		}
		eventSeconds, err := utils.TFToSecSafe(event.Timeframe)
		if err != nil {
			return false, err
		}
		if tf != "1m" && seconds >= eventSeconds {
			result.Coarse++
		}
		result.PhysicalTimeframes[tf]++
		return true, nil
	}
	return false, nil
}

func parseNumber(s string) float64 {
	n, _ := strconv.ParseFloat(s, 64)
	return n
}
