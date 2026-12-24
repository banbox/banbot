package control

import (
	"cmp"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"math"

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

func (s *RemoteCommandService) runForceEnter(cmd RemoteCommand) (*RemoteCommandResult, *errs.Error) {
	if !cmd.Confirmed {
		return nil, errs.NewMsg(errs.CodeParamInvalid, "manual entry requires confirmation")
	}
	entry := cmd.Entry
	if entry.Side != "long" && entry.Side != "short" {
		return nil, errs.NewMsg(errs.CodeParamInvalid, "side must be long or short")
	}
	if !remoteFinite(entry.Cost) || entry.Cost <= 0 || !remoteFinite(entry.Limit) || entry.Limit < 0 ||
		!remoteFinite(entry.StopLoss) || entry.StopLoss < 0 {
		return nil, errs.NewMsg(errs.CodeParamInvalid, "entry cost must be positive; limit and stop loss must be nonnegative")
	}
	if !remoteFinite(entry.TakeProfit) || entry.TakeProfit < 0 || !remoteExitPct(entry.StopLossPct, entry.StopLoss) ||
		!remoteExitPct(entry.TakeProfitPct, entry.TakeProfit) {
		return nil, errs.NewMsg(errs.CodeParamInvalid,
			"take profit must be nonnegative; percentages must be in (0,1) and not combined with a price")
	}
	if s.Deps.Core == nil || s.Deps.Clock == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "runtime core and clock are required")
	}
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
	err = func() *errs.Error {
		defer state.Mu.Unlock()
		if cmd.Approval != nil {
			until := s.EntryPauseUntil(cmd.Account)
			if err := s.checkMCPJobBoundary(cmd, state, until); err != nil {
				return err
			}
		}
		return engine.Of(job).SubmitEnter(req)
	}()
	if err != nil {
		return nil, err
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
	return res, err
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
