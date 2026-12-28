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
	Unused  int `json:"unused"`  // recorded within the replayed time, but the run never asked on that bar
}

// unusedProposals counts the recorded questions about bars of (fromMS, toMS] that no question of the run found.
// a.mu is held.
func (a *adviceReplay) unusedProposals(fromMS, toMS int64) int {
	unused := map[string]bool{}
	for _, r := range a.records {
		if r.Kind == advice.KindPropose && r.BarEndMS > fromMS && r.BarEndMS <= toMS && !a.used[r.Key] {
			unused[r.Key] = true
		}
	}
	return len(unused)
}

// proposalEntry starts the entry ID of an order made from a proposal.
const proposalEntry = "proposal:"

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
	rec, match := a.answered(q, pt, snap, frozen, bounds)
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
		a.used[rec.Key] = true
		got.answer = aientry.Answer(rec, bounds)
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
	if old := a.window.Add(pt, ticket); old != "" {
		delete(a.proposals, old)
	}
	return ticket, ""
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
	if got == nil {
		return strat.ProposalAnswer{Reason: strat.ProposalStalePrice}
	}
	return aientry.Resolve(got.record, got.bounds, got.answer, refPrice)
}

// EntryOrdered implements engine.AdviceOrderObserver.
func (a *adviceReplay) EntryOrdered(entryID string, orderID int64, _ string) {
	if !strings.HasPrefix(entryID, proposalEntry) {
		a.reviewOrdered(entryID, orderID)
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	a.report.Proposals.Entered++
}
