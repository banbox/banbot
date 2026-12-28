package opt

import (
	"cmp"
	"strconv"
	"strings"

	"github.com/banbox/banbot/biz/aientry"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/llm/advice"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banbot/strat/engine"
	"github.com/banbox/banexg/errs"
)

var (
	_ engine.ProposalPort        = (*adviceReplay)(nil)
	_ engine.AdviceOrderObserver = (*adviceReplay)(nil)
)

// AdviceProposals counts what the recording answered to the proposals of a run.
type AdviceProposals struct {
	Hit     int `json:"hit"`     // recorded with the same market data and account state
	Drifted int `json:"drifted"` // recorded with the same market data, another account state
	Miss    int `json:"miss"`    // not recorded, or other market data or facts
	None    int `json:"none"`    // recorded answers that allow no entry
	Entered int `json:"entered"` // became entry orders; one that never filled is not in the order history
}

// proposalEntry starts the entry ID of an order made from a proposal.
const proposalEntry = "proposal:"

// keptProposals is how many tickets of one job are kept: ProposeSpec.ValidBars is at most 3, plus the newest one.
const keptProposals = 4

type proposalReplayed struct {
	answer strat.ProposalAnswer
	record advice.Record
	bounds advice.Bounds
}

// AskProposal implements engine.ProposalPort: the recorded answer is looked up at once and handed over with the
// next bar, as the answer of a model would be.
func (a *adviceReplay) AskProposal(q engine.ProposalQuestion) (string, string) {
	pt, snap, bounds := aientry.Request(q, a.cfg.ShareAccountData)
	frozen, err := snap.Freeze()
	if err != nil {
		return "", strat.ProposalError
	}
	if len(frozen.JSON) > advice.MaxProposalInput {
		return "", strat.ProposalTooLarge
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	count := a.report.Proposals
	rec, match := a.answered(pt, snap, frozen, bounds)
	got := &proposalReplayed{record: rec, bounds: bounds, answer: strat.ProposalAnswer{RecordID: rec.ID, Note: rec.Reason}}
	switch match {
	case advice.Miss:
		count.Miss++
		got.answer.Reason = strat.ProposalMiss
		if a.report.FirstMissMS == 0 {
			a.report.FirstMissMS = q.NowMS
		}
		if a.cfg.MissAction() == config.AdviceMissError {
			a.fail(errs.NewMsg(core.ErrBadConfig, "ai_advice replay: policy %s, %s asks for an entry at %d, but the recording has no answer for this bar and input; record again, keep the facts of the strategy the same, or set ai_advice.replay.on_miss: block",
				q.Policy, q.Instrument, q.BarMS))
		}
	case advice.Exact:
		count.Hit++
	case advice.Drifted:
		count.Drifted++
	case advice.NotInForce:
		if rec.AccountHash == frozen.AccountHash {
			count.Hit++
		} else {
			count.Drifted++
		}
	}
	if match != advice.Miss {
		got.answer = replayedProposal(rec, bounds)
		if match == advice.NotInForce {
			// recorded, but its answer never was in force: no entry, whatever the record says
			got.answer = strat.ProposalAnswer{RecordID: rec.ID, Note: rec.Reason, Reason: cmp.Or(got.answer.Reason, strat.ProposalTimeout)}
		}
		if got.answer.Reason != "" {
			count.None++
		}
	}
	a.asked++
	ticket := strconv.Itoa(a.asked)
	a.proposals[ticket] = got
	// a job asks at most once a bar and an answer lasts a few bars: older tickets can no longer be entered
	subject := [4]string{pt.Policy, pt.Account, pt.Instrument, pt.TimeFrame}
	live := append(a.live[subject], ticket)
	if len(live) > keptProposals {
		delete(a.proposals, live[0])
		live = live[1:]
	}
	a.live[subject] = live
	return ticket, ""
}

// replayedProposal is the answer of a record under the bounds that hold now.
func replayedProposal(rec advice.Record, bounds advice.Bounds) strat.ProposalAnswer {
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

// TakeProposal implements engine.ProposalPort.
func (a *adviceReplay) TakeProposal(ticket string) (strat.ProposalAnswer, bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	got := a.proposals[ticket]
	if got == nil {
		return strat.ProposalAnswer{}, false
	}
	return got.answer, true
}

// ResolveProposal implements engine.ProposalPort.
func (a *adviceReplay) ResolveProposal(ticket string, refPrice float64) strat.ProposalAnswer {
	a.mu.Lock()
	defer a.mu.Unlock()
	got := a.proposals[ticket]
	if got == nil || got.answer.Reason != "" {
		return strat.ProposalAnswer{Reason: strat.ProposalStalePrice}
	}
	bounds := got.bounds
	bounds.RefPrice = refPrice
	out := replayedProposal(got.record, bounds)
	if out.Reason != "" {
		out.Reason = strat.ProposalStalePrice
	}
	return out
}

// EntryOrdered implements engine.AdviceOrderObserver.
func (a *adviceReplay) EntryOrdered(entryID string, _ int64, _ string) {
	if !strings.HasPrefix(entryID, proposalEntry) {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	a.report.Proposals.Entered++
}
