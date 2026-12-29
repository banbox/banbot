package approval

import (
	"time"

	"github.com/banbox/banbot/biz/control"
	"github.com/banbox/banbot/web/mcp"
)

type DispatchLimits struct {
	Window                time.Duration
	MaxCalls, MaxInFlight int
	MaxCumulative         map[string]float64
	// DailyCalls/DailyNotional cap the UTC day. Dispatches that provably did not execute (failed, stale, expired)
	// are released from the quota; unresolved ones (dispatching, unknown) stay charged until reconciled.
	DailyCalls    int
	DailyNotional map[string]float64
	// Scope is the principal whose dispatches count against these limits; empty means the record's applicant.
	// config.PairedKeysPrincipal counts the dispatches of every paired key together.
	Scope string
}

type Command struct {
	OrderID      int64                `json:"order_id,omitempty"`
	All          bool                 `json:"all,omitempty"`
	Enable       bool                 `json:"enabled"`
	DisableHours int                  `json:"disable_hours,omitempty"`
	Job          *control.RemoteJobID `json:"job,omitempty"`
	Entry        *control.RemoteEntry `json:"entry,omitempty"`
	Params       map[string]float64   `json:"params,omitempty"`
}

type Target struct {
	OrderID   int64   `json:"order_id,omitempty"`
	Pair      string  `json:"pair,omitempty"`
	Strategy  string  `json:"strategy,omitempty"`
	Timeframe string  `json:"timeframe,omitempty"`
	Notional  float64 `json:"notional"`
	Currency  string  `json:"currency,omitempty"`
	State     string  `json:"state"`
	Quantity  float64 `json:"quantity,omitempty"`
}

type Preview struct {
	Parameters Command            `json:"parameters"`
	Targets    []Target           `json:"targets"`
	Notional   map[string]float64 `json:"notional"`
}

type Result struct {
	Submitted    bool                         `json:"submitted"`
	CloseCount   int                          `json:"close_count"`
	FailedCount  int                          `json:"failed_count"`
	EntryUntilMS int64                        `json:"entry_until_ms,omitempty"`
	Targets      []control.RemoteCloseOutcome `json:"targets,omitempty"`
}

// Key describes the paired API key a request was filed with, as it was at that time.
type Key struct {
	ID    string `json:"id"`
	Label string `json:"label"`
	// Owner is the person who created the key.
	Owner string `json:"owner"`
}

// PairedKey is a usable paired key on one account: Level is the lower of the key's and its creator's.
type PairedKey struct {
	Key
	Level mcp.Level
}

type Record struct {
	ID             string          `json:"id"`
	Node           string          `json:"node"`
	Account        string          `json:"account"`
	Action         string          `json:"action"`
	Applicant      string          `json:"applicant"`
	Actor          string          `json:"actor"`
	Key            *Key            `json:"key,omitempty"`
	IdempotencyKey string          `json:"idempotency_key"`
	Fingerprint    string          `json:"fingerprint"`
	Status         string          `json:"status"`
	Approver       string          `json:"approver,omitempty"`
	Reason         string          `json:"reason,omitempty"`
	CreatedAtMS    int64           `json:"created_at_ms"`
	ExpiresAtMS    int64           `json:"expires_at_ms"`
	ApprovedAtMS   int64           `json:"approved_at_ms,omitempty"`
	DispatchedAtMS int64           `json:"dispatched_at_ms,omitempty"`
	CompletedAtMS  int64           `json:"completed_at_ms,omitempty"`
	Preview        Preview         `json:"preview"`
	Result         *Result         `json:"result,omitempty"`
	Reconciliation *Reconciliation `json:"reconciliation,omitempty"`
	Command        Command         `json:"command"`
}

func (r Record) RemoteCommand() control.RemoteCommand {
	c := r.Command
	cmd := control.RemoteCommand{Source: control.RemoteSourceMCP, Action: r.Action, Account: r.Account, Principal: r.Applicant,
		Actor: r.Actor, Idempotency: r.IdempotencyKey, OrderID: c.OrderID, All: c.All,
		Enable: c.Enable, DisableHours: c.DisableHours, Params: c.Params}
	switch r.Action {
	case "close_all_orders":
		cmd.Action = control.RemoteActionCloseOrder
	case "pause_entries", "resume_entries":
		cmd.Action = control.RemoteActionSetEntryPause
	case "enable_job", "disable_job":
		cmd.Action = control.RemoteActionSetJobEnabled
	}
	if c.Job != nil {
		cmd.Job = *c.Job
	}
	if c.Entry != nil {
		cmd.Entry = *c.Entry
	}
	return cmd
}

const (
	// TTL is how long a pending approval can be decided.
	TTL = 2 * time.Minute
	// Window is the rolling window of the per-rule call quota.
	Window     = time.Hour
	MaxTargets = 100

	ReconcileInterval = 10 * time.Second
	DispatchTimeout   = 2 * time.Minute
	reconcileBatch    = 64
)
