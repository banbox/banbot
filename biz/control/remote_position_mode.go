package control

import (
	"crypto/sha256"
	"encoding/json"

	"github.com/banbox/banexg/errs"
)

// RemoteActionSetPositionMode switches the position mode (one-way / hedge) of the account's exchange account. It
// is an explicit, audited operator action (the Dashboard): nothing starts it on its own.
const RemoteActionSetPositionMode = "set_position_mode"

// PositionModeSwitchResult is the outcome of the switch: the modes before and after, read from the exchange.
type PositionModeSwitchResult struct {
	Before, After string
	Changed       bool
}

func positionModeDigest(cmd RemoteCommand, _ bool) ([32]byte, *errs.Error) {
	encoded, _ := json.Marshal(struct{ Mode string }{cmd.PositionMode})
	return sha256.Sum256(encoded), nil
}

// runPositionMode runs the caller's switch executor (it goes through the account's single writer and refuses
// while the account has positions or orders); the command pipeline around it adds the kill switch, the account
// check, the rate limit, the idempotency and the audit row.
func (s *RemoteCommandService) runPositionMode(cmd RemoteCommand) (*RemoteCommandResult, *errs.Error) {
	if cmd.PositionMode == "" {
		return nil, errs.NewMsg(errs.CodeParamRequired, "position mode required")
	}
	if cmd.ExecPositionMode == nil {
		return nil, errs.NewMsg(errs.CodeParamRequired, "position mode executor required")
	}
	switched, err := cmd.ExecPositionMode(cmd.PositionMode)
	if err != nil {
		return nil, err
	}
	return &RemoteCommandResult{Submitted: switched.Changed, PositionMode: switched.After, PositionModeBefore: switched.Before}, nil
}
