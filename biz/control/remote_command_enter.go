package control

import (
	"cmp"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"math"
	"time"

	"github.com/banbox/banbot/strat/engine"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

type RemoteEntry struct {
	Side     string  `json:"side"`
	Cost     float64 `json:"cost"`
	Limit    float64 `json:"limit"`
	StopLoss float64 `json:"stop_loss"`
	// TakeProfit is a price. The Pct fields are price moves in (0,1) from the limit, else the current price; each
	// excludes its price field. An entry whose stop cannot be set is refused.
	StopLossPct   float64 `json:"stop_loss_pct,omitempty"`
	TakeProfit    float64 `json:"take_profit,omitempty"`
	TakeProfitPct float64 `json:"take_profit_pct,omitempty"`
	// Tag is the entry tag; only a script rule sets it, a manual entry is "user_open".
	Tag string `json:"-"`
}

// remoteExitPct reports whether an entry's percentage exit is unset or usable.
func remoteExitPct(pct, price float64) bool {
	return remoteFinite(pct) && pct >= 0 && pct < 1 && (pct == 0 || price == 0)
}

// checkForceEnter rejects a manual entry request that cannot be run at all.
func (s *RemoteCommandService) checkForceEnter(cmd RemoteCommand) *errs.Error {
	if !cmd.Confirmed {
		return errs.NewMsg(errs.CodeParamInvalid, "manual entry requires confirmation")
	}
	entry := cmd.Entry
	if entry.Side != "long" && entry.Side != "short" {
		return errs.NewMsg(errs.CodeParamInvalid, "side must be long or short")
	}
	if !remoteFinite(entry.Cost) || entry.Cost <= 0 || !remoteFinite(entry.Limit) || entry.Limit < 0 ||
		!remoteFinite(entry.StopLoss) || entry.StopLoss < 0 {
		return errs.NewMsg(errs.CodeParamInvalid, "entry cost must be positive; limit and stop loss must be nonnegative")
	}
	if !remoteFinite(entry.TakeProfit) || entry.TakeProfit < 0 || !remoteExitPct(entry.StopLossPct, entry.StopLoss) ||
		!remoteExitPct(entry.TakeProfitPct, entry.TakeProfit) {
		return errs.NewMsg(errs.CodeParamInvalid,
			"take profit must be nonnegative; percentages must be in (0,1) and not combined with a price")
	}
	if s.Deps.Core == nil || s.Deps.Clock == nil {
		return errs.NewMsg(core.ErrBadConfig, "runtime core and clock are required")
	}
	return nil
}

func (s *RemoteCommandService) runForceEnter(cmd RemoteCommand) (*RemoteCommandResult, *errs.Error) {
	if err := s.checkForceEnter(cmd); err != nil {
		return nil, err
	}
	entry := cmd.Entry
	mgr, err := s.remoteOrderManager(cmd.Account)
	if err != nil {
		return nil, err
	}
	job := s.remoteJob(cmd.Account, cmd.Job)
	if job == nil || job.Env == nil {
		return nil, errs.NewMsg(errs.CodeParamInvalid, "strategy task is not available")
	}
	state, err := s.lockRemoteJob(cmd, job)
	if err != nil {
		return nil, err
	}
	if engine.Of(job).IsWarmUpState() || engine.Of(job).PairRemovalPending() || s.EntryPauseUntil(cmd.Account) > s.clockMS() {
		state.Mu.Unlock()
		return nil, errs.NewMsg(errs.CodeParamInvalid, "strategy task or account is paused or not ready for entry")
	}
	req := &strat.EnterReq{
		Tag: cmp.Or(entry.Tag, core.EnterTagUserOpen), Short: entry.Side == "short", LegalCost: entry.Cost,
		Limit: entry.Limit, StopLoss: entry.StopLoss, TakeProfit: entry.TakeProfit, OrderType: core.OrderTypeMarket,
	}
	if entry.StopLossPct > 0 || entry.TakeProfitPct > 0 {
		price := entry.Limit
		if price <= 0 {
			side := banexg.OdSideBuy
			if req.Short {
				side = banexg.OdSideSell
			}
			price = engine.Of(job).Eng().CurrentPrice(side)
		}
		if !remoteFinite(price) || price <= 0 {
			state.Mu.Unlock()
			return nil, errs.NewMsg(errs.CodeParamInvalid, "no price to resolve the stop loss or take profit percentage")
		}
		req.StopLossVal, req.TakeProfitVal = price*entry.StopLossPct, price*entry.TakeProfitPct
	}
	if entry.Limit > 0 {
		req.OrderType = core.OrderTypeLimit
	}
	if cmd.Idempotency != "" {
		req.CommandID = entryCommandID(cmd)
	}
	if cmd.Approval != nil {
		req.CommandID = "approval/" + cmd.Approval.Id
	}
	// The order manager reports what became of this one request: it is submitted through the job's queue, where a
	// refusal (size, admission, account owner) would otherwise only reach the strategy and the log.
	var outcome <-chan string
	if watcher, ok := mgr.(entryWatcher); ok {
		if req.CommandID == "" {
			req.CommandID = "remote/" + rand.Text()
		}
		var stop func()
		outcome, stop = watcher.WatchEntry(req.CommandID)
		defer stop()
	}
	err = func() *errs.Error {
		defer state.Mu.Unlock()
		if cmd.Approval != nil {
			until := s.EntryPauseUntil(cmd.Account)
			if err := s.checkMCPJobBoundary(cmd, state, until); err != nil {
				return err
			}
		}
		if cmd.Action == RemoteActionScriptEnter {
			// a script decided on this entry; the person who activated the script did not
			return engine.Of(job).SubmitEnter(req)
		}
		return engine.Of(job).SubmitManualEnter(req)
	}()
	if err != nil {
		return nil, err
	}
	if reason := engine.Of(job).Eng().Refusal(req); reason != "" {
		return entryRejected(reason)
	}
	// Another dispatch may already be processing this job and drain the request.
	// Report submission here. A fill is only observable through the order view.
	res := &RemoteCommandResult{Submitted: true}
	_, _, err = mgr.ProcessOrders(job)
	// The order exists only once the request was processed.
	if ids, ok := mgr.(commandOrders); ok && req.CommandID != "" {
		if id, found := ids.OrderIDByCommand(req.CommandID); found {
			res.OrderIDs = []int64{id}
		}
	}
	if err != nil || outcome == nil {
		return res, err
	}
	// The account owner answers asynchronously; without an answer in time the request stays "submitted".
	timer := time.NewTimer(entryOutcomeWait)
	defer timer.Stop()
	select {
	case reason := <-outcome:
		if reason != "" {
			return entryRejected(reason)
		}
	case <-timer.C:
	case <-s.Deps.Context().Done():
	}
	return res, nil
}

// entryWatcher is the order manager that can report what became of one entry request (orders.TSOrderMgr).
type entryWatcher interface {
	WatchEntry(commandID string) (<-chan string, func())
}

var entryOutcomeWait = 5 * time.Second

// entryRefusalText explains the reason codes that need it; other codes are shown as they are.
var entryRefusalText = map[string]string{
	"size_rejected":               "the size is below the instrument's minimum quantity or notional, or above the strategy allowance",
	"venue_minimum":               "the size is below the venue minimum",
	"ladder_unsupported":          "the take-profit ladder cannot be expressed",
	strat.RejectRoundsToZero:      "the quantity rounds to zero",
	strat.RejectInsufficientFunds: "insufficient funds",
	"risk_limit":                  "the account or strategy risk limit would be exceeded",
	"admission_limit":             "the open-order limit of the account is reached",
	"max_open_orders":             "the open-order limit of the account is reached",
	"account_entry_disabled":      "new entries are disabled for the account",
	"pair_banned":                 "the symbol is banned for new entries",
}

func entryRejected(reason string) (*RemoteCommandResult, *errs.Error) {
	msg := "entry rejected: " + reason
	if text := entryRefusalText[reason]; text != "" {
		msg = "entry rejected: " + text + " (" + reason + ")"
	}
	return &RemoteCommandResult{Rejected: reason}, errs.NewMsg(errs.CodeParamInvalid, "%s", msg)
}

func remoteFinite(value float64) bool {
	return !math.IsNaN(value) && !math.IsInf(value, 0)
}

func (s *RemoteCommandService) clockMS() int64 {
	return s.Deps.Clock.TimeMS()
}

func (s *RemoteCommandService) EntryPauseUntil(account string) int64 {
	if s.Deps.Core == nil {
		return 0
	}
	until, _ := s.Deps.Core.NoEnterUntilFor(account)
	return until
}

func (s *RemoteCommandService) runEntryPause(cmd RemoteCommand) (*RemoteCommandResult, *errs.Error) {
	if _, err := s.remoteOrderManager(cmd.Account); err != nil {
		return nil, err
	}
	if cmd.Enable && cmd.DisableHours != 0 || !cmd.Enable && (cmd.DisableHours < 1 || cmd.DisableHours > 168) || cmd.UntilMS != 0 {
		return nil, errs.NewMsg(errs.CodeParamInvalid, "resume entry or pause it for 1 to 168 hours")
	}
	if cmd.Approval != nil {
		return s.runApprovedMCPEntryPause(cmd)
	}
	return s.runTradingSwitch(cmd)
}

// entryCommandID is the order manager's id of the entry a remote command queues.
func entryCommandID(cmd RemoteCommand) string {
	scope, _ := json.Marshal([]string{cmd.Source, cmd.commandPrincipal(), cmd.Account, cmd.Action, cmd.Idempotency})
	return fmt.Sprintf("remote/%x", sha256.Sum256(scope))
}

// commandOrders is an order manager that knows which order an entry command created.
type commandOrders interface {
	OrderIDByCommand(commandID string) (int64, bool)
}
