// Package approval is the approval domain of a live robot: the durable journal (SQLite), rule policy,
// preview and quota checks, the dispatch guard, dispatching an approved command and reconciling interrupted
// dispatches. It knows nothing about HTTP; the live server adapts it through the Ports it is given.
package approval

import (
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"

	acct "github.com/banbox/banbot/biz/account"
	"github.com/banbox/banbot/biz/control"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/notify"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banexg/errs"
)

// Remote is the part of the remote command service the approval domain uses.
type Remote interface {
	CanOperate(account string) bool
	EntryPauseUntil(account string) int64
	MCPApprovalJobState(account string, id control.RemoteJobID) (control.RemoteJobControl, bool)
	MCPApprovalEvidence(account, strategy, commandID string, orderID int64) (acct.RemoteApprovalEvidence, bool)
	MCPApprovalOutcome(cmd control.RemoteCommand) (*control.RemoteCommandResult, bool)
	MCPApprovalAudit(account string, ids []string) (map[string]control.RemoteAuditRecord, error)
	DispatchApprovedMCP(cmd control.RemoteCommand, id string, closeIDs []int64, check, admit func() *errs.Error, boundary func(control.RemoteMCPDispatchState) *errs.Error) (*control.RemoteMCPResult, *errs.Error)
}

// Ports are the runtime services the approval domain needs from its host.
type Ports interface {
	Remote() Remote
	// Users are the configured dashboard users; LevelOf maps a user's MCP level name to a level.
	Users() []*config.UserConfig
	LevelOf(name string) mcp.Level
	// PairedKey looks up a paired API key for account: not revoked or expired, scoped to the account, and its
	// creator still an administrator of it.
	PairedKey(id, account string) (PairedKey, bool)
	// OpenOrders returns the open orders of an account with the lock that guards them (nil lock: unavailable).
	OpenOrders(account string) (map[int64]*ormo.InOutOrder, sync.Locker)
	OrderQuote(order *ormo.InOutOrder) string
	Price(pair string) float64
	PriceSid(sid int32) float64
	NowMS() int64
	// DefaultAccount is the only account this runtime serves, or "".
	DefaultAccount() string
	// DryRun reports a paper runtime; CoreReady that the trading core is attached.
	DryRun() bool
	CoreReady() bool
	TripKillSwitch(reason, by, account string)
	// Kill is the kill switch the robot's runtime shares with its owner.
	Kill() *core.KillSwitch
}

// Options configure a Service.
type Options struct {
	Policy      config.LiveMCPApprovalConfig
	Level       mcp.Level
	DataDir     string
	Real        bool
	RealAccount string
	Notifier    notify.Notifier
	// DashboardURL is the public origin of the dashboard for links in notifications; empty leaves paths.
	DashboardURL string
}

// Service owns the journal and the dispatch machinery of one robot.
type Service struct {
	Policy config.LiveMCPApprovalConfig
	Level  mcp.Level
	Store  *Store
	// Real marks a real (non dry_run) account that passed every prerequisite; RealAccount is its only tradable account.
	Real        bool
	RealAccount string
	Notifier    notify.Notifier
	// DashboardURL prefixes the links of notifications.
	DashboardURL string
	// PasswordSlots bounds concurrent password verifications of approvers.
	PasswordSlots chan struct{}

	ports         Ports
	blockFile     string
	dispatchDir   string
	stopReconcile chan struct{}
	active        sync.Map
	dispatchSlots chan struct{}
	workers       sync.WaitGroup
	failStreak    atomic.Int32
}

// New opens the journal under opts.DataDir.
func New(opts Options, ports Ports) (*Service, error) {
	store, err := OpenStore(opts.DataDir)
	if err != nil {
		return nil, err
	}
	return &Service{Policy: opts.Policy, Level: opts.Level, Store: store, Real: opts.Real, RealAccount: opts.RealAccount,
		Notifier: opts.Notifier, DashboardURL: opts.DashboardURL, ports: ports,
		blockFile:     filepath.Join(opts.DataDir, "mcp-approvals.block"),
		dispatchDir:   filepath.Join(opts.DataDir, ".live-approval-dispatch"),
		dispatchSlots: make(chan struct{}, 8), PasswordSlots: make(chan struct{}, 2)}, nil
}

// ApprovalPath is the dashboard page of one approval.
func ApprovalPath(id string) string { return "/dash/approvals?id=" + id }

// Slippage is the buffer added to estimated notionals.
func (a *Service) Slippage() float64 {
	if a == nil {
		return 0
	}
	return a.Policy.Slippage(a.Real)
}

// EnvOK is the gate for the approval service: dry_run always, a real account only once it was accepted.
func (a *Service) EnvOK() bool { return a.ports.DryRun() || a.Real && a.ports.CoreReady() }

// ResetFailures clears the consecutive dispatch failure streak (kill switch reset).
func (a *Service) ResetFailures() { a.failStreak.Store(0) }

// kill returns the robot's kill switch (nil for a nil service).
func (a *Service) kill() *core.KillSwitch {
	if a == nil || a.ports == nil {
		return nil
	}
	return a.ports.Kill()
}

// blockedReason is why no new request is taken now, or "". The kill switch is reported by the caller.
func (a *Service) blockedReason() string {
	switch {
	case !a.EnvOK():
		return "the real account is not ready for approvals yet"
	case a.Policy.Blocked:
		return "api_server.mcp.approvals.blocked is true"
	case a.MarkerBlocked():
		return "the file " + filepath.Base(a.blockFile) + " in the bot's data directory blocks them; an operator must remove it"
	}
	return ""
}

// Blocked is true while the kill switch is tripped, the config sets blocked, or the marker file exists.
func (a *Service) Blocked() bool {
	if a == nil || a.kill().Tripped() {
		return true
	}
	return a.MarkerBlocked()
}

// MarkerBlocked covers the blocked config key and the mcp-approvals.block marker file.
func (a *Service) MarkerBlocked() bool {
	if a == nil || a.Policy.Blocked {
		return true
	}
	_, err := os.Lstat(a.blockFile)
	return !errors.Is(err, os.ErrNotExist)
}

// SyncBlockMarker links the blocked config key and the marker file to the kill switch on a real account.
func (a *Service) SyncBlockMarker() {
	if a == nil || !a.Real || a.kill().Tripped() || !a.MarkerBlocked() {
		return
	}
	a.ports.TripKillSwitch("approvals_blocked", "system", a.RealAccount)
}

// Close stops the reconciler, waits for running dispatches and closes the journal.
func (a *Service) Close() {
	if a != nil {
		if a.stopReconcile != nil {
			close(a.stopReconcile)
		}
		a.workers.Wait()
		_ = a.Store.Close()
	}
}

func toolErr(stage, field, reason string) *mcp.ToolError {
	return &mcp.ToolError{Stage: stage, Field: field, Reason: reason}
}

// ToolError maps a journal error to the shared API error.
func ToolError(err error) *mcp.ToolError {
	switch {
	case errors.Is(err, ErrNotFound):
		return &mcp.ToolError{Code: mcp.CodeNotFound, Stage: "lookup", Field: "id", Reason: "approval not found"}
	case errors.Is(err, ErrConflict), errors.Is(err, ErrExpired):
		return &mcp.ToolError{Code: mcp.CodeConflict, Stage: "state", Field: "id", Reason: "approval is not in a decidable state"}
	case errors.Is(err, ErrDaily):
		return &mcp.ToolError{Code: mcp.CodeRateLimited, Stage: "limit", Reason: "daily_limit" + limitDetail(err, "")}
	case errors.Is(err, ErrLimit):
		return &mcp.ToolError{Code: mcp.CodeRateLimited, Stage: "limit", Reason: "approval limit reached" + limitDetail(err, "")}
	default:
		return &mcp.ToolError{Code: mcp.CodeUnavailable, Stage: "lookup", Reason: "approval journal unavailable"}
	}
}

// BlockFile is the marker file that blocks approvals while it exists.
func (a *Service) BlockFile() string { return a.blockFile }

// DB exposes the journal connection to tests that corrupt or inspect it.
func (s *Store) DB() *sql.DB { return s.db }
