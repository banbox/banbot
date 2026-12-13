package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"sort"

	"github.com/banbox/banbot/execution/dnum"
)

// LossStopWindow pauses new entries when account equity fell by MaxLossRate or
// more over the trailing WindowMS.
type LossStopWindow struct {
	WindowMS    int64
	MaxLossRate dnum.Dec
}

// LossStopPolicy is the account-level loss circuit breaker. Equity is settled
// cash plus the marked value of every open position, so realized results, fees,
// funding and floating losses all count. A breach pauses entries for PauseMS;
// reductions and protection are never paused. An empty policy disables it.
type LossStopPolicy struct {
	Windows []LossStopWindow
	PauseMS int64
}

func (p LossStopPolicy) Enabled() bool { return len(p.Windows) > 0 }

func (p LossStopPolicy) Validate() error {
	if !p.Enabled() {
		if p.PauseMS != 0 {
			return errors.New("execution: loss stop pause requires a window")
		}
		return nil
	}
	if p.PauseMS <= 0 {
		return errors.New("execution: loss stop requires a positive pause")
	}
	seen := make(map[int64]bool, len(p.Windows))
	for _, w := range p.Windows {
		if w.WindowMS < lossStopMinBucketMS || seen[w.WindowMS] || !w.MaxLossRate.IsPositive() || w.MaxLossRate.GreaterThan(dnum.NewFromInt(1)) {
			return errors.New("execution: invalid loss stop window")
		}
		seen[w.WindowMS] = true
	}
	return nil
}

func (p LossStopPolicy) Equal(other LossStopPolicy) bool {
	if p.PauseMS != other.PauseMS || len(p.Windows) != len(other.Windows) {
		return false
	}
	for i, w := range p.Windows {
		if w.WindowMS != other.Windows[i].WindowMS || !w.MaxLossRate.Equal(other.Windows[i].MaxLossRate) {
			return false
		}
	}
	return true
}

// LossStopStatus is the durable breaker state shared by every robot of the
// account. Entries are paused while now < PausedUntilMS.
type LossStopStatus struct {
	Policy          LossStopPolicy
	PausedUntilMS   int64
	TrippedAtMS     int64
	TrippedWindowMS int64
	TrippedLossRate dnum.Dec
	// Reason says what paused the entries: "loss_stop" (a loss window) or "maintenance_margin" (a paper account
	// below its maintenance margin); empty before the first pause.
	Reason string `json:",omitempty"`
}

type LossStopSample struct {
	AtMS   int64
	Equity dnum.Dec
}

type LossStopState struct {
	LossStopStatus
	Samples []LossStopSample
}

const (
	lossStopMinBucketMS = int64(60_000)
	lossStopMaxSamples  = 360
)

func (st *LossStopState) bucketMS() int64 {
	longest := int64(0)
	for _, w := range st.Policy.Windows {
		longest = max(longest, w.WindowMS)
	}
	return max(lossStopMinBucketMS, longest/lossStopMaxSamples)
}

// observe records one equity observation and trips the breaker when a window's
// loss rate reaches its limit. It reports whether the state changed.
//
// A window compares against the latest sample at or before its start. When
// that sample is too old to represent the start (the account was not observed
// for a while) or absent (the account is younger than the window), the oldest
// sample inside the window is used instead: the measured period shrinks rather
// than silently growing beyond the configured window.
func (st *LossStopState) Observe(now int64, equity dnum.Dec) bool {
	if !st.Policy.Enabled() || now <= 0 {
		return false
	}
	bucket := st.bucketMS()
	longest := int64(0)
	for _, w := range st.Policy.Windows {
		longest = max(longest, w.WindowMS)
	}
	changed := false
	if n := len(st.Samples); n == 0 || now-st.Samples[n-1].AtMS >= bucket {
		st.Samples = append(st.Samples, LossStopSample{AtMS: now, Equity: equity})
		changed = true
	}
	for len(st.Samples) > 1 && st.Samples[1].AtMS <= now-longest {
		st.Samples = st.Samples[1:]
		changed = true
	}
	if now < st.PausedUntilMS {
		return changed
	}
	windows := append([]LossStopWindow(nil), st.Policy.Windows...)
	sort.Slice(windows, func(a, b int) bool { return windows[a].WindowMS < windows[b].WindowMS })
	for _, w := range windows {
		start := now - w.WindowMS
		var ref *LossStopSample
		for i := range st.Samples {
			if st.Samples[i].AtMS > start {
				break
			}
			ref = &st.Samples[i]
		}
		if ref != nil && start-ref.AtMS > max(2*bucket, w.WindowMS/2) {
			ref = nil
		}
		if ref == nil {
			for i := range st.Samples {
				if st.Samples[i].AtMS > start && st.Samples[i].AtMS < now {
					ref = &st.Samples[i]
					break
				}
			}
		}
		if ref == nil || !ref.Equity.IsPositive() {
			continue
		}
		rate := ref.Equity.Sub(equity).Div(ref.Equity)
		if rate.LessThan(w.MaxLossRate) {
			continue
		}
		st.PausedUntilMS = now + st.Policy.PauseMS
		st.TrippedAtMS, st.TrippedWindowMS, st.TrippedLossRate, st.Reason = now, w.WindowMS, rate, "loss_stop"
		return true
	}
	return changed
}

const lossStopCheckpoint = "loss-stop-v1"

func (s *Store) LossStopState(ctx context.Context) (LossStopState, error) {
	var state LossStopState
	body, err := s.StrategyCheckpoint(ctx, "account-risk", lossStopCheckpoint)
	if errors.Is(err, sql.ErrNoRows) {
		return state, nil
	}
	if err != nil {
		return state, err
	}
	err = json.Unmarshal(body, &state)
	return state, err
}

func (s *Store) SaveLossStopState(ctx context.Context, state LossStopState) error {
	body, err := json.Marshal(state)
	if err != nil {
		return err
	}
	return s.SaveStrategyCheckpoint(ctx, "account-risk", lossStopCheckpoint, body)
}
