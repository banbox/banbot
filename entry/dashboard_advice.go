package entry

import (
	llmadvice "github.com/banbox/banbot/llm/advice"
	runtimepkg "github.com/banbox/banbot/runtime"
	"github.com/banbox/banbot/web/live/advice"
)

// dashboardAdvice shows the ai_advice service of a runtime to the dashboard and MCP reads of its account.
type dashboardAdvice struct{ runtimepkg.AdviceService }

var _ advice.Service = dashboardAdvice{}

// Status implements advice.Service.
func (d dashboardAdvice) Status() advice.Status {
	s := d.AdviceService.Status()
	out := advice.Status{Mode: s.Mode, Source: s.Source, Account: s.Account, Usage: s.Usage, SharedUsage: s.SharedUsage, UsageKnown: s.UsageKnown,
		Failed: s.Failed, ClockLeadMS: s.ClockLeadMS, EveryMS: s.EveryMS, TTLMS: s.TTLMS,
		Entries: advice.EntryCounts{Passed: s.Entries.Passed, Scaled: s.Entries.Scaled, Blocked: s.Entries.Blocked, ByReason: s.Entries.ByReason},
		Limits:  llmadvice.Budget{CallsPerDay: s.Limits.CallsPerDay, TokensPerDay: s.Limits.TokensPerDay, USDPerDay: s.Limits.USDPerDay},
		Breaker: s.Breaker, BreakerUntilMS: s.BreakerUntilMS, SkippedTicks: s.SkippedTicks, Failures: s.Failures, LastError: s.LastError}
	out.Propose = s.Propose
	if r := s.Review; r != nil {
		out.Review = &advice.Review{Apply: r.Apply, Applied: r.Applied, Dropped: r.Dropped, Unavailable: r.Unavailable, SkippedByKind: r.SkippedByKind, Entries: r.Entries, Positions: r.Positions, Usage: r.Usage, SharedUsage: r.SharedUsage, UsageKnown: r.UsageKnown,
			Limits:  llmadvice.Budget{CallsPerDay: r.Limits.CallsPerDay, TokensPerDay: r.Limits.TokensPerDay, USDPerDay: r.Limits.USDPerDay},
			Breaker: r.Breaker, BreakerUntilMS: r.BreakerUntilMS, Eligible: r.Eligible, Asked: r.Asked, OK: r.OK, Failed: r.Failed,
			Skipped: r.Skipped, LastError: r.LastError}
	}
	for _, p := range s.Postures {
		out.Postures = append(out.Postures, advice.Posture{Policy: p.Policy, Instrument: p.Instrument, State: p.State, Applied: p.Applied,
			RecordID: p.RecordID, AllowLong: p.AllowLong, AllowShort: p.AllowShort, Ratio: p.Ratio, Confidence: p.Confidence,
			Reason: p.Reason, Model: p.Model, VisibleMS: p.VisibleMS, ExpiresMS: p.ExpiresMS,
			Bars: p.Bars, BarsWanted: p.BarsWanted})
	}
	return out
}
