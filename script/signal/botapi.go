package signal

// JSON of the bot rule API between the site and a bot. The routes are not served yet.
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
	Rules []RuleStatus `json:"rules"`
}

// EventsPage holds events with Seq greater than the requested cursor, ascending.
type EventsPage struct {
	Events []Event `json:"events"`
	Next   int64   `json:"next"` // cursor of the next page
}

// ReplayRequest asks the bot to replay a rule it may not be running.
type ReplayRequest struct {
	Rule           RuleSpec           `json:"rule"`
	FromMS         int64              `json:"from_ms"`
	ToMS           int64              `json:"to_ms"`
	Position       *SyntheticPosition `json:"position,omitempty"`
	MaxEvaluations int                `json:"max_evaluations,omitempty"`
}
