package control

import (
	"context"
	"time"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banexg/errs"
)

// RemoteActionUnfreezeRisk lifts the risk freeze of the bound execution account. It is an explicit, audited
// operator action (the Dashboard, Telegram /unfreeze): the account is re-verified against the venue first and
// stays frozen when that fails.
const RemoteActionUnfreezeRisk = "unfreeze_risk"

// the reconciliation behind an unfreeze reads orders, settlements and the account from the venue
const unfreezeTimeout = 45 * time.Second

func (s *RemoteCommandService) runUnfreezeRisk(cmd RemoteCommand) (*RemoteCommandResult, *errs.Error) {
	parent := s.Deps.Context()
	ctx, cancel := context.WithTimeout(parent, unfreezeTimeout)
	defer cancel()
	bound, err := s.Deps.DashboardLedger(false).UnfreezeRisk(ctx, cmd.commandPrincipal())
	if !bound {
		return nil, errs.NewMsg(core.ErrBadConfig, "no execution account is bound")
	}
	if err != nil {
		return nil, errs.NewMsg(core.ErrRunTime, "%s", err.Error())
	}
	return &RemoteCommandResult{Submitted: true}, nil
}
