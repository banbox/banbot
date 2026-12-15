package preflight

import (
	"context"
	"errors"
	"fmt"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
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

// ErrPositionModeNoSession is returned when the account has no contract session whose venue can switch modes.
var ErrPositionModeNoSession = errors.New("the account has no contract market whose venue can switch the position mode")

// SwitchAccountPositionMode is the start-less way to change the exchange account's position mode (a start gate
// refused the account's mode and no robot runs to host the Dashboard). It switches every contract session of
// the account the configuration binds, reads the mode back and evaluates the account's policy again. The venue
// refuses while the account has positions or open orders (errs.CodePositionModeConflict). It takes no account
// lease: run it with the bot of the account stopped (a running bot switches through its Dashboard instead, where
// the single writer of the account does the switch).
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
	for _, probe := range plans[0].probes {
		exchange := markets.Get(probe.label).Trade.Exchange()
		if !contractSession(sessionMarketType(exchange)) {
			continue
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

func containsName(list []string, name string) bool {
	for _, item := range list {
		if item == name {
			return true
		}
	}
	return false
}
