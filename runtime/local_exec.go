package runtime

import (
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
	"github.com/banbox/banbot/execution/venue"
	exgmarket "github.com/banbox/banbot/exg/market"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// localExec is the composition without a borrowed account. fenced marks a production runtime whose venue
// sessions are wrapped by the per-account SDK senders (LegacyExecutionOptions).
type localExec struct{ fenced bool }

func (e *localExec) binding() biz.ExecBinding             { return biz.LocalExec() }
func (e *localExec) bridge() *biz.SharedOrderBridgeConfig { return nil }
func (e *localExec) borrow() *account.SharedAccountBorrow { return nil }
func (e *localExec) owner() *account.AccountHandle        { return nil }
func (e *localExec) liveData() bool                       { return false }
func (e *localExec) holdsAccounts() bool                  { return e.fenced }
func (e *localExec) stop()                                {}

// LegacyExecutionOptions (the fenced localExec) fences the SDK writes of a production runtime: every trading venue session of the
// runtime's markets is wrapped (venue.LegacyExchange) and each of its accounts gets one owned sender.
type LegacyExecutionOptions struct {
	// VenueSessionIdentity is the stable identity of the trading session of a runtime that trades on ONE venue
	// session. Empty = derived per session as "<venue id>:<env>", which a runtime with several trading venues
	// requires.
	VenueSessionIdentity string
	SenderLeaseDir       string
}

func (o LegacyExecutionOptions) Validate() error {
	if strings.TrimSpace(o.VenueSessionIdentity) != o.VenueSessionIdentity || !filepath.IsAbs(o.SenderLeaseDir) {
		return errors.New("runtime: legacy sender requires stable session identity and absolute shared lease directory")
	}
	return nil
}

// sessionIdentity is the identity of one trading venue session under these options.
func (o LegacyExecutionOptions) sessionIdentity(venue *exgmarket.Venue, env string, sessions int) (string, error) {
	if o.VenueSessionIdentity != "" {
		if sessions > 1 {
			return "", errors.New("runtime: one legacy sender identity cannot name several trading venue sessions")
		}
		return o.VenueSessionIdentity, nil
	}
	if venue == nil || venue.ID == "" || env == "" {
		return "", errors.New("runtime: legacy sender requires a venue id and an environment")
	}
	if sessions > 1 && venue.Type != "" {
		return venue.ID + "/" + venue.Type + ":" + env, nil
	}
	return venue.ID + ":" + env, nil
}

// bindLegacyVenues wraps every trading venue session of the runtime's markets with the senders of the accounts
// bound to it, and returns the runtime's own view of the markets with the fenced sessions in place of the shared
// ones. An account trades through the session of its own broker only: its `venue`, or the only trading session.
func (p *Process) bindLegacyVenues(runtime *Runtime, markets *exgmarket.Markets, options LegacyExecutionOptions) (*exgmarket.Markets, []*venue.LegacyExchange, func(bool), error) {
	sessions := markets.TradeVenues()
	if len(sessions) == 0 {
		for _, market := range markets.List() {
			// the typed "market has no broker" error of the first data-only market
			if _, err := market.TradeExchange(); err != nil {
				return nil, nil, nil, err
			}
		}
		return nil, nil, nil, errs.NewMsg(errs.CodeNotSupport, "the legacy order sender needs a market with a broker: no market of this runtime can trade")
	}
	var wrappers []*venue.LegacyExchange
	var finishers []func(bool)
	finish := func(success bool) {
		for _, done := range finishers {
			done(success)
		}
	}
	view := markets
	for _, session := range sessions {
		accounts := make(map[string]bool)
		for name, account := range runtime.Accounts.Map() {
			if account == nil || account.NoTrade {
				continue
			}
			if len(sessions) == 1 || account.Venue == session.ID {
				accounts[name] = true
			}
		}
		if len(accounts) == 0 {
			if len(sessions) == 1 {
				finish(false)
				return nil, nil, nil, errors.New("runtime: legacy sender requires a trading account")
			}
			// no account of this runtime trades on the venue: its session carries no credentials to write with
			continue
		}
		identity, err := options.sessionIdentity(session, runtime.Core.EnvKind().String(), len(sessions))
		if err != nil {
			finish(false)
			return nil, nil, nil, err
		}
		bound := options
		bound.VenueSessionIdentity = identity
		wrapped, done, err := p.bindLegacyAccounts(runtime, session.Exchange(), bound, accounts)
		if err != nil {
			finish(false)
			return nil, nil, nil, err
		}
		wrappers, finishers = append(wrappers, wrapped), append(finishers, done)
		view = view.Rebind(session.Exchange(), wrapped)
	}
	return view, wrappers, finish, nil
}

type legacySenderBinding struct {
	sender      *venue.LegacySender
	exchange    banexg.BanExchange
	options     LegacyExecutionOptions
	domains     []string
	pending     int
	established bool
}

// bindLegacyExchange fences one venue session for every trading account of the runtime.
func (p *Process) bindLegacyExchange(runtime *Runtime, exchange banexg.BanExchange, options LegacyExecutionOptions) (*venue.LegacyExchange, func(bool), error) {
	return p.bindLegacyAccounts(runtime, exchange, options, nil)
}

// bindLegacyAccounts fences one venue session for the named accounts of the runtime (nil = every trading
// account).
func (p *Process) bindLegacyAccounts(runtime *Runtime, exchange banexg.BanExchange, options LegacyExecutionOptions, only map[string]bool) (*venue.LegacyExchange, func(bool), error) {
	if options.VenueSessionIdentity == "" {
		return nil, nil, errors.New("runtime: legacy sender requires stable session identity and absolute shared lease directory")
	}
	if runtime.Core.EnvKind() != core.EnvProd || runtime.Config.View() == nil {
		return nil, nil, errors.New("runtime: legacy sender requires explicit production account configuration")
	}
	domains := map[string]bool{}
	for _, domain := range runtime.Config.View().QuoteCurrencies() {
		domains[domain] = true
	}
	// Loaded normalized markets describe old full-key lease domains. Acquiring
	// those locks also fences an older executable for every declared currency.
	for _, market := range exchange.GetCurMarkets() {
		if market == nil {
			continue
		}
		domain := market.Settle
		if market.Spot {
			domain = market.Quote
		}
		if domain != "" {
			domains[domain] = true
		}
	}
	var settlements []string
	for domain := range domains {
		if domain == "" || strings.TrimSpace(domain) != domain {
			return nil, nil, errors.New("runtime: legacy sender settlement domains must be canonical")
		}
		settlements = append(settlements, domain)
	}
	slices.Sort(settlements)
	if len(settlements) == 0 {
		return nil, nil, errors.New("runtime: legacy sender requires declared stake or market settlement domains")
	}
	p.sharedAccountMu.Lock()
	defer p.sharedAccountMu.Unlock()
	senders := make(map[string]*venue.LegacySender)
	var borrowed []string
	finishLocked := func(success bool) {
		for _, identity := range borrowed {
			binding := p.legacySenders[identity]
			binding.pending--
			binding.established = binding.established || success
			if binding.pending == 0 && !binding.established {
				binding.sender.Close()
				delete(p.legacySenders, identity)
			}
		}
	}
	rollback := func(err error) (*venue.LegacyExchange, func(bool), error) {
		finishLocked(false)
		return nil, nil, err
	}
	for account, config := range runtime.Accounts.Map() {
		if config == nil || config.NoTrade || only != nil && !only[account] {
			continue
		}
		key := ledger.AccountKey{VenueSessionIdentity: options.VenueSessionIdentity, Account: account, SettlementDomain: settlements[0]}
		if err := key.Validate(); err != nil {
			return rollback(err)
		}
		identity := store.SenderIdentity(key)
		for sharedKey := range p.sharedAccounts {
			if store.SenderIdentity(sharedKey) == identity {
				return rollback(fmt.Errorf("runtime: physical account already owns shared execution"))
			}
		}
		if binding := p.legacySenders[identity]; binding != nil {
			if binding.exchange != exchange || binding.options != options || !slices.Equal(binding.domains, settlements) {
				return rollback(fmt.Errorf("runtime: physical account cannot bind a second SDK session or sender policy"))
			}
			senders[account] = binding.sender
			binding.pending++
			borrowed = append(borrowed, identity)
			continue
		}
		keeper, err := p.accountOwners.Acquire(key)
		if err != nil {
			return rollback(err)
		}
		sender, err := venue.NewLegacySender(keeper, settlements, options.SenderLeaseDir)
		if err != nil {
			keeper.Release()
			return rollback(fmt.Errorf("runtime: physical account sender lease unavailable: %w", err))
		}
		if p.legacySenders == nil {
			p.legacySenders = make(map[string]*legacySenderBinding)
		}
		p.legacySenders[identity] = &legacySenderBinding{sender: sender, exchange: exchange, options: options, domains: settlements, pending: 1}
		borrowed = append(borrowed, identity)
		senders[account] = sender
	}
	// the runtime's default account is the venue's default only when it trades there
	defaultAccount := runtime.defaultAccount
	if only != nil && senders[defaultAccount] == nil {
		defaultAccount = ""
	}
	wrapped, err := venue.NewLegacyExchange(runtime.Core.Context(), exchange, defaultAccount, senders)
	if err != nil {
		return rollback(err)
	}
	finish := func(success bool) {
		p.sharedAccountMu.Lock()
		defer p.sharedAccountMu.Unlock()
		finishLocked(success)
	}
	return wrapped, finish, nil
}
