package entry

import (
	"context"
	"errors"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/entry/preflight"
	exacct "github.com/banbox/banbot/execution/account"
	exgvenue "github.com/banbox/banbot/exg/venue"
	"github.com/banbox/banbot/market/rule"
	"github.com/banbox/banbot/market/rule/profile"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// hedgePatch is the rule layer that makes an instrument keep its long and short positions apart (the
// two-sided Book of the ledger: the order path names the position side of every order).
var hedgePatch = func() *rule.Patch {
	patch, err := profile.ParsePatch([]byte("position: {mode: hedge}"))
	if err != nil {
		panic(err)
	}
	return patch
}()

// positionModeLayer is the rule patch an account's effective position mode adds to its contracts: hedge mode
// makes them two-sided; one-way mode needs none (the rule profiles of the venues' contracts are net). nil for an
// instrument that has no position mode (a spot instrument, an option) and for a venue that declares none, whose
// own profile decides (a futures broker with a two-sided counter).
func positionModeLayer(effective string, venue banexg.Venue, ins *orm.Instrument) *rule.Patch {
	if effective != banexg.PosModeHedge || ins == nil || ins.Kind != orm.KindPerp && ins.Kind != orm.KindFuture {
		return nil
	}
	if !exgvenue.PositionModeCaps(venue).Hedge {
		return nil
	}
	return hedgePatch
}

// positionLayer is positionModeLayer of the account's effective mode (nil for a nil venue).
func (v *accountVenue) positionLayer(ins *orm.Instrument) *rule.Patch {
	if v == nil {
		return nil
	}
	return positionModeLayer(v.PositionMode, v.Exchange, ins)
}

// bindPositionMode fixes the position mode the account trades in (accountVenue.PositionMode): the mode of the
// account's policy, read from the exchange for `auto`. A real session whose mode the policy does not accept
// is left to the account check (the start gate runs it before this); here an unreadable mode under `auto` is an
// error because the instruments cannot be shaped without it. A simulated (dry_run) account has no exchange
// account: auto means one-way there.
func (v *accountVenue) bindPositionMode(ctx context.Context, cfg *config.Config) error {
	policy := cfg.PositionModeOf(v.Account)
	v.PositionPolicy = policy
	switch policy {
	case config.PositionModeHedge:
		v.PositionMode = banexg.PosModeHedge
	case config.PositionModeAuto:
		v.PositionMode = banexg.PosModeOneWay
		if v.Paper {
			return nil
		}
		mode, err := preflight.ReadPositionMode(ctx, v.Exchange, v.Account)
		if err != nil {
			code := errs.CodeAccountRestricted
			var typed *errs.Error
			if errors.As(err, &typed) && typed != nil && exacct.TransientAccountReadError(typed) {
				code = typed.Code // a network failure is not a restricted account: a restart may succeed
			}
			return errs.NewMsg(code, "account %s: position_mode auto cannot read the position mode of the exchange account: %v", v.Account, err)
		}
		if mode != banexg.PosModeHedge && mode != banexg.PosModeOneWay {
			return errs.NewMsg(errs.CodeAccountRestricted, "account %s: position_mode auto needs the exchange to report its position mode, %s does not", v.Account, exgvenue.VenueID(v.Exchange))
		}
		v.PositionMode = mode
	default:
		v.PositionMode = banexg.PosModeOneWay
	}
	return nil
}
