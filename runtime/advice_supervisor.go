package runtime

import (
	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/llm/advice"
	"github.com/banbox/banbot/strat/engine"
)

// AdviceService is the ai_advice of one dry_run account: it asks the model for a market posture on a timer, or takes
// pushed ones, and answers the entry gate of the strategies. It is safe for concurrent use.
type AdviceService interface {
	// Status is the current state. It reads the day's usage from the store, waiting at most a moment for it.
	Status() AdviceStatus
	// Store holds the decisions of every account that uses the same data directory.
	Store() advice.Store
	// PushPosture validates, records and publishes a posture computed outside. Only posture.source push takes one.
	// An answer that breaks a rule is returned as its stored record, with status invalid, together with the error.
	PushPosture(p advice.PushedPosture) (advice.Record, error)
}

// AdviceStatus is what AdviceService.Status reports. Reason texts come from a model and are untrusted: show them as
// plain text only.
type AdviceStatus struct {
	Mode     string          `json:"mode"`   // shadow | paper
	Source   string          `json:"source"` // builtin | push
	Account  string          `json:"account"`
	Model    string          `json:"model"` // llm_models entry, "" with source push
	EveryMS  int64           `json:"every_ms"`
	TTLMS    int64           `json:"ttl_ms"`
	Postures []AdvicePosture `json:"postures"`

	Usage      advice.Usage `json:"usage"` // of the current UTC day, all accounts of the store
	UsageKnown bool         `json:"usage_known"`
	Limits     AdviceLimits `json:"limits"`

	Breaker        string `json:"breaker"` // why the model is not asked at the moment, "" when it is
	BreakerUntilMS int64  `json:"breaker_until_ms"`

	Ticks        int64  `json:"ticks"`         // rounds started
	SkippedTicks int64  `json:"skipped_ticks"` // rounds not started because the one before was still running
	Running      bool   `json:"running"`
	LastTickMS   int64  `json:"last_tick_ms"`
	Failures     int    `json:"failures"`   // questions without a posture since the last one that brought one
	LastError    string `json:"last_error"` // code of the last failed question

	Entries      AdviceEntryCounts `json:"entries"`       // since the start of the run
	DroppedNotes int64             `json:"dropped_notes"` // records of what the gate did that were lost to a full queue
}

// AdviceLimits is the daily budget; USDPerDay 0 is no limit.
type AdviceLimits struct {
	CallsPerDay  int     `json:"calls_per_day"`
	TokensPerDay int64   `json:"tokens_per_day"`
	USDPerDay    float64 `json:"usd_per_day"`
}

// AdvicePosture is the posture of a policy as the gate sees it now, or would see it in mode shadow.
type AdvicePosture struct {
	Policy     string  `json:"policy"`
	Instrument string  `json:"instrument"` // <market>@<symbol>, * for all
	State      string  `json:"state"`      // none | active | expired | not_yet_visible
	Applied    bool    `json:"applied"`    // entries are decided by it; false in mode shadow
	RecordID   string  `json:"record_id"`  // the fields from here on are set in state active
	AllowLong  bool    `json:"allow_long"`
	AllowShort bool    `json:"allow_short"`
	Ratio      float64 `json:"ratio"`
	Confidence float64 `json:"confidence"`
	Reason     string  `json:"reason"` // untrusted
	Model      string  `json:"model"`
	VisibleMS  int64   `json:"visible_ms"`
	ExpiresMS  int64   `json:"expires_ms"`
}

// AdviceEntryCounts counts what the gate answered to new entries; in mode shadow, what it would have answered.
type AdviceEntryCounts struct {
	Passed   int64            `json:"passed"`
	Scaled   int64            `json:"scaled"`
	Blocked  int64            `json:"blocked"`
	ByReason map[string]int64 `json:"by_reason"`
}

type adviceServiceKey struct{}

// Advice is the ai_advice service of the runtime, nil when it is not enabled.
func (r *Runtime) Advice() AdviceService {
	if r == nil {
		return nil
	}
	return adviceOfState(r.Strategies)
}

// AdviceOf is Runtime.Advice for code that holds the dependencies of a runtime.
func AdviceOf(deps *biz.RuntimeDeps) AdviceService {
	if deps == nil {
		return nil
	}
	return adviceOfState(deps.Strategies)
}

func adviceOfState(s *engine.State) AdviceService {
	if s == nil {
		return nil
	}
	service, _ := s.Ext(adviceServiceKey{}).(AdviceService)
	return service
}
