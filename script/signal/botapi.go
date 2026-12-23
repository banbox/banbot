package signal

// JSON of the bot rule API between the site and a bot, served by web/live/safeguard/rules_api.go. Every route is
// scoped to the account of the X-Account header.
//
//	PUT  /api/bot/rules                       DesiredSet -> RulesState
//	GET  /api/bot/rules                       RulesState
//	GET  /api/bot/rules/events?after=&limit=  EventsPage
//	POST /api/bot/rules/replay                ReplayRequest -> ReplayResult
//	POST /api/bot/rules/kill                  (empty) -> RulesState

// Sync states of a rule on its host.
const (
	SyncRunning = "running"
	SyncError   = "error"
)

// RuleSpec is one rule the host must run. ID is the script name (meta.name).
type RuleSpec struct {
	ID         string     `json:"id"`
	Version    int        `json:"version"`
	Hash       string     `json:"hash"`
	Source     string     `json:"source"`
	Activation Activation `json:"activation"`
}

// DesiredSet is the complete set of rules of one bot; rules not listed are stopped.
type DesiredSet struct {
	Rules []RuleSpec `json:"rules"`
	// Resume lifts the kill switch of POST /rules/kill; a sync without it never does.
	Resume bool `json:"resume,omitempty"`
	// AccountLimits override the per-account defaults (20 rule entries a day, notional 5 x the largest max_cost).
	AccountLimits *AccountLimits `json:"account_limits,omitempty"`
}

// AccountLimits bound the entries of all rules of one account per UTC day. Zero selects the default.
type AccountLimits struct {
	MaxEntriesPerDay int     `json:"max_entries_per_day,omitempty"`
	MaxDailyNotional float64 `json:"max_daily_notional,omitempty"`
}

// RuleStatus is what the host does with one rule.
type RuleStatus struct {
	ID        string `json:"id"`
	Version   int    `json:"version"`
	Hash      string `json:"hash"`
	SyncState string `json:"sync_state"`
	Error     string `json:"error,omitempty"`
}

// RulesState answers a sync or a status read.
type RulesState struct {
	Rules  []RuleStatus `json:"rules"`
	Killed bool         `json:"killed,omitempty"` // no rule may act until a sync with resume
}

// EventsPage holds events with Seq greater than the requested cursor, ascending.
type EventsPage struct {
	Events []Event `json:"events"`
	Next   int64   `json:"next"` // cursor of the next page
	// Latest is the highest sequence stored; a cursor above it means the journal was recreated.
	Latest int64 `json:"latest"`
}

// ReplayRequest asks the bot to replay a rule it may not be running.
type ReplayRequest struct {
	Rule           RuleSpec           `json:"rule"`
	FromMS         int64              `json:"from_ms"`
	ToMS           int64              `json:"to_ms"`
	Position       *SyntheticPosition `json:"position,omitempty"`
	MaxEvaluations int                `json:"max_evaluations,omitempty"`
}
