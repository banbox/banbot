// Package rtenv defines Env, the immutable set of runtime-owned handles that
// every runtime-facing package (biz, data, goods, strat) shares.
//
// A Runtime builds one Env at construction and hands the same pointer to each
// package. A package adds its own handles in a Deps struct that embeds *Env,
// so the six shared handles exist exactly once instead of being copied into
// each package's dependency bag. An Env is never mutated after it is
// published; a derived runtime (an isolated provider, a relay) builds a new
// one with With.
package rtenv

import (
	"context"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	exgmarket "github.com/banbox/banbot/exg/market"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/storage"
)

// Env is the shared, read-only runtime context.
type Env struct {
	// Core is the runtime's run mode, admission and cancellation state.
	Core *core.State
	// Clock is the runtime's real or simulated time.
	Clock *btime.ClockState
	// Config is the runtime's immutable configuration snapshot.
	Config *config.Spec
	// Symbols is the instrument catalog, bound to Markets.
	Symbols *catalog.Catalog
	// Storage is the explicit database handle set.
	Storage *storage.Storage
	// Markets are the runtime's markets. A venue is reached from an
	// instrument through Markets.MarketOf / Symbols.MarketFor.
	Markets *exgmarket.Markets
	// Kill is the kill switch of the process owner the runtime belongs to; every runtime of one owner shares it.
	// nil is a switch nobody can trip (unbound handles in tests).
	Kill *core.KillSwitch
}

// Context is the runtime's cancellation context: code below the composition roots takes its ctx from here (or
// from its caller) instead of creating a root. An Env without a bound runtime state has no lifetime, so it
// yields context.Background(); this is the one sanctioned fallback for such unbound handles.
func (e *Env) Context() context.Context {
	if e != nil && e.Core != nil {
		if ctx := e.Core.Context(); ctx != nil {
			return ctx
		}
	}
	return context.Background()
}

// ConfigView returns the snapshot's configuration (nil without a snapshot).
// The result is read-only.
func (e *Env) ConfigView() *config.Config {
	if e == nil {
		return nil
	}
	return e.Config.View()
}

// With returns a copy of e that fn may modify before it is published. A nil e
// starts from an empty Env.
func (e *Env) With(fn func(*Env)) *Env {
	next := &Env{}
	if e != nil {
		*next = *e
	}
	if fn != nil {
		fn(next)
	}
	return next
}

// MarketOf returns the market that serves an instrument: its market in the
// catalog, else the runtime's only market (an instrument no catalog knows, a
// runtime without a catalog). nil with several markets and no match: nothing
// guesses a venue. The nil result is usable: its venue accessors return nil.
func (e *Env) MarketOf(ins *orm.Instrument) *exgmarket.MarketCtx {
	if e == nil {
		return nil
	}
	if e.Symbols != nil && e.Symbols.Markets().Len() > 0 {
		return e.Symbols.MarketFor(ins)
	}
	return e.onlyMarket()
}

// MarketOfSymbol is MarketOf for a canonical symbol (an unknown symbol falls
// back to the only market).
func (e *Env) MarketOfSymbol(symbol string) *exgmarket.MarketCtx {
	if e == nil {
		return nil
	}
	if e.Symbols != nil && e.Symbols.Markets().Len() > 0 {
		return e.Symbols.MarketForSymbol(symbol)
	}
	return e.onlyMarket()
}

func (e *Env) onlyMarket() *exgmarket.MarketCtx {
	if e.Markets.Len() != 1 {
		return nil
	}
	return e.Markets.First()
}

// DataDir is the data directory of the configuration snapshot ("" without one).
func (e *Env) DataDir() string {
	if e == nil || e.Config == nil {
		return ""
	}
	return e.Config.DataDir()
}
