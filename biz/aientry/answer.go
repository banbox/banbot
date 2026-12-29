package aientry

import (
	"github.com/banbox/banbot/llm/advice"
	"github.com/banbox/banbot/strat"
)

// Kept is how many tickets of one job a port keeps: ProposeSpec.ValidBars is at most 3, plus the newest one.
const Kept = 4

// Answer is what a record says under the bounds that hold now.
func Answer(rec advice.Record, bounds advice.Bounds) strat.ProposalAnswer {
	out := strat.ProposalAnswer{RecordID: rec.ID, Note: rec.Reason}
	if rec.Status != advice.StatusOK {
		out.Reason = advice.ReasonCode(rec)
		return out
	}
	_, v, err := rec.Apply(bounds)
	ratio, ok := v.EntryScale()
	switch {
	case err != nil:
		out.Reason = advice.ErrorReason(err, strat.ProposalStalePrice)
	case !ok:
		out.Reason = strat.ProposalModelNone
	default:
		out.Side, out.Ratio, out.Stop = v.Side, ratio, v.StopPrice
	}
	return out
}

// Resolve judges a record again for an entry at refPrice. first is what was handed over before: an answer that
// allowed no entry then allows none now.
func Resolve(rec advice.Record, bounds advice.Bounds, first strat.ProposalAnswer, refPrice float64) strat.ProposalAnswer {
	if first.Reason == "" {
		bounds.RefPrice = refPrice
		if out := Answer(rec, bounds); out.Reason == "" {
			return out
		}
	}
	return strat.ProposalAnswer{Reason: strat.ProposalStalePrice}
}

// Window keeps the newest Kept tickets of every job. The zero value is ready.
type Window struct{ jobs map[[4]string][]string }

// Add notes a ticket of a job and returns the one that no entry can name any longer, "" when there is none.
func (w *Window) Add(pt advice.Point, ticket string) (dropped string) {
	if w.jobs == nil {
		w.jobs = map[[4]string][]string{}
	}
	key := [4]string{pt.Policy, pt.Account, pt.Instrument, pt.TimeFrame}
	live := append(w.jobs[key], ticket)
	if len(live) > Kept {
		dropped, live = live[0], live[1:]
	}
	w.jobs[key] = live
	return dropped
}

// Jobs is how many jobs have asked.
func (w *Window) Jobs() int { return len(w.jobs) }
