package runner

import (
	"context"
	"maps"

	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/hub"
	"github.com/banbox/banbot/execution/ledger"
	faccount "github.com/banbox/banbot/factor/account"
	"github.com/banbox/banbot/factor/backtest"
)

// AccountSpec derives what an account sink needs from the run configuration. The maps are copies.
func (c Config) AccountSpec() faccount.Spec {
	e := c.Execution
	e.Instruments = maps.Clone(e.Instruments)
	return faccount.Spec{
		Execution: e, AccountID: c.AccountID, StrategyID: c.StrategyID, Currency: c.Manifest.Currency,
		InitialNAV: c.InitialNAV, AccountInitialNAV: c.AccountInitialNAV, Costs: c.Manifest.Costs,
		DecisionInterval: c.DecisionInterval, ExpiryMS: c.ExpiryMS, SIDMap: maps.Clone(c.Snapshot.SIDMap),
	}
}

// NewPaperSink defaults to an in-memory ledger and local simulated venue.
// Explicit disk paths opt into a fresh durable diagnostic ledger.
func NewPaperSink(ctx context.Context, c Config) (*faccount.AccountSink, func() error, error) {
	return faccount.NewPaperSink(ctx, c.AccountSpec())
}

// NewPaperSinkWithAccount lets the outer process retain account ownership;
// standalone callers use the same logic with a run-local registry.
func NewPaperSinkWithAccount(ctx context.Context, c Config, factory faccount.PaperAccountFactory) (*faccount.AccountSink, func() error, error) {
	return faccount.NewPaperSinkWithAccount(ctx, c.AccountSpec(), factory)
}

// NewPaperSinks creates one account owner/venue per account within this run,
// allocates each strategy's budget and retains any unallocated account cash.
func NewPaperSinks(ctx context.Context, configs []Config) ([]Sink, func() error, error) {
	return NewPaperSinksWithAccounts(ctx, configs, nil)
}

func NewPaperSinksWithAccounts(ctx context.Context, configs []Config, factory faccount.PaperAccountFactory) ([]Sink, func() error, error) {
	specs := make([]faccount.Spec, len(configs))
	for i, c := range configs {
		specs[i] = c.AccountSpec()
	}
	paper, cleanup, err := faccount.NewPaperSinksWithAccounts(ctx, specs, factory)
	if err != nil {
		return nil, nil, err
	}
	sinks := make([]Sink, len(paper))
	for i, s := range paper {
		sinks[i] = s
	}
	return sinks, cleanup, nil
}

// NewHubAccountSink binds a strategy to an already registered hub contributor.
// Account credentials, risk registration and data/private streams stay at hub.
func NewHubAccountSink(ctx context.Context, client *hub.HubClient, accountKey ledger.AccountKey, claim account.StrategyWriterClaim, config Config, clock func() int64) (*faccount.AccountSink, error) {
	cloned, err := CloneConfig(config)
	if err != nil {
		return nil, err
	}
	return faccount.NewHubAccountSink(ctx, client, accountKey, claim, cloned.AccountSpec(), clock)
}

// optionQuoteExempt uses committed account settlement, never an elapsed clock or absent quote, to release a
// zero allocation's execution quote requirement; sinks without account evidence never exempt.
func optionQuoteExempt(ctx context.Context, sink Sink, sid int32, zero bool, now int64) (bool, error) {
	account, ok := sink.(*faccount.AccountSink)
	if !ok {
		return false, nil
	}
	return account.OptionQuoteExempt(ctx, sid, zero, now)
}

func terminalQuoteExempt(ctx context.Context, sink Sink, book *backtest.Book, sid int32, zero bool) (bool, error) {
	if book != nil {
		return book.TerminalQuoteExempt(sid, zero)
	}
	account, ok := sink.(*faccount.AccountSink)
	if !ok {
		return false, nil
	}
	return account.TerminalQuoteExempt(ctx, sid, zero)
}
