package preflight

import (
	"context"
	"errors"
	"fmt"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
	exgmarket "github.com/banbox/banbot/exg/market"
	exgvenue "github.com/banbox/banbot/exg/venue"
	"github.com/banbox/banexg"
)

// PositionModeSwitch is the outcome of SwitchAccountPositionMode (`tool position-mode`).
type PositionModeSwitch struct {
	Account string `json:"account"`
	Venue   string `json:"venue"`
	// MarketType is the venue session the switch was made on (the venue's position mode is account-wide per
	// contract family: linear / inverse).
	MarketType string `json:"market_type"`
	Policy     string `json:"policy"`
	Before     string `json:"before"`
	After      string `json:"after"`
	Changed    bool   `json:"changed"`
	// Issue is the position-mode verdict of the account after the switch against its policy; nil = it passes.
	Issue *PositionModeIssue `json:"issue,omitempty"`
}

// ErrAccountBusy is returned (wrapped) when the account's lease is held: a running bot is the single writer of the
// account, and its position mode is switched from that bot's Dashboard.
var ErrAccountBusy = errors.New("a running bot holds the account")

// ErrPositionModeNoSession is returned when the account has no contract session whose venue can switch modes.
var ErrPositionModeNoSession = errors.New("the account has no contract market whose venue can switch the position mode")

// SwitchAccountPositionMode is the start-less way to change the exchange account's position mode (a start gate
// refused the account's mode and no robot runs to host the Dashboard). It switches every contract session of
// the account the configuration binds, reads the mode back and evaluates the account's policy again. The venue
// refuses while the account has positions or open orders (errs.CodePositionModeConflict). With
// AccountsOptions.LeaseDir it first takes the account lease a running production bot holds (the same key, from
// exgmarket.Venue.SessionIdentity) and returns ErrAccountBusy while one does: the single writer of a running
// account switches through its Dashboard instead.
func SwitchAccountPositionMode(ctx context.Context, cfg *config.Config, account, mode string, opts AccountsOptions) ([]PositionModeSwitch, error) {
	mode, perr := banexg.ParsePositionModeArg(mode)
	if perr != nil {
		return nil, perr
	}
	if !containsName(tradableAccounts(cfg), account) {
		return nil, ErrUnknownAccount
	}
	env := opts.Env
	if env == "" {
		env = cfg.Env
	}
	if env != core.RunEnvProd && env != core.RunEnvTest {
		return nil, fmt.Errorf("position mode is switched on a real account: env is %q, use prod or test", env)
	}
	check := cfg.Clone()
	check.Env = env
	sessions := 1
	if opts.LeaseDir != "" {
		// the identity of a session depends on how many trading sessions the bot's markets open
		bot, mErr := exgmarket.NewMarkets(check, exgmarket.MarketOptions{Env: env, RealAccounts: true, TradeOnly: true, New: opts.NewVenue})
		if mErr != nil {
			return nil, mErr
		}
		sessions = len(bot.TradeVenues())
		bot.Close()
	}
	plans := planAccountChecks(check, []string{account}, SelectDeclared, opts)
	if len(check.Markets) == 0 || check.Accounts[account].Secret(plans[0].venue, env).Empty() {
		return nil, ErrPositionModeNoSession
	}
	markets, mErr := exgmarket.NewMarkets(check, exgmarket.MarketOptions{Env: env, RealAccounts: true, TradeOnly: true, New: opts.NewVenue})
	if mErr != nil {
		return nil, mErr
	}
	defer markets.Close()
	var out []PositionModeSwitch
	held := make(map[string]bool)
	for _, probe := range plans[0].probes {
		session := markets.Get(probe.label).Trade
		exchange := session.Exchange()
		if !contractSession(sessionMarketType(exchange)) {
			continue
		}
		if opts.LeaseDir != "" {
			release, err := holdAccount(session, env, account, sessions, opts.LeaseDir, held)
			if err != nil {
				return out, err
			}
			defer func() { _ = release() }()
		}
		setter, ok := exgvenue.Capability[banexg.PositionModeSetter](exchange)
		if !ok {
			continue
		}
		before, err := ReadPositionMode(ctx, exchange, account)
		if err != nil {
			return out, err
		}
		item := PositionModeSwitch{Account: account, Venue: plans[0].venue, MarketType: sessionMarketType(exchange), Policy: check.PositionModeOf(account), Before: before, After: before}
		if before != mode {
			params := map[string]interface{}{banexg.ParamAccount: account, banexg.ParamContext: ctx}
			if setErr := setter.SetPositionMode(mode, params); setErr != nil {
				return out, setErr
			}
			item.Changed = true
			if item.After, err = ReadPositionMode(ctx, exchange, account); err != nil {
				return out, err
			}
		}
		item.Issue = EvaluatePositionMode(item.Policy, item.After, exchange).Issue
		out = append(out, item)
	}
	if len(out) == 0 {
		return nil, ErrPositionModeNoSession
	}
	return out, nil
}

// holdAccount takes the physical-account lease of the session (once per identity) that a production bot's fenced
// sender holds for the same account.
func holdAccount(session *exgmarket.Venue, env, account string, sessions int, leaseDir string, held map[string]bool) (func() error, error) {
	identity, err := session.SessionIdentity(env, sessions)
	if err != nil {
		return nil, err
	}
	if held[identity] {
		return func() error { return nil }, nil
	}
	release, err := store.AcquireStoreLease(store.SenderIdentity(ledger.AccountKey{VenueSessionIdentity: identity, Account: account}), leaseDir)
	if errors.Is(err, store.ErrLeaseHeld) {
		return nil, fmt.Errorf("%w: account %q on %s", ErrAccountBusy, account, identity)
	}
	if err != nil {
		return nil, err
	}
	held[identity] = true
	return release, nil
}

func containsName(list []string, name string) bool {
	for _, item := range list {
		if item == name {
			return true
		}
	}
	return false
}
