package runtime

import (
	"context"
	"fmt"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/config"
	datasource "github.com/banbox/banbot/data/source"
	"go.uber.org/zap"
)

// ForkOptions describes a runtime derived from an existing one.
type ForkOptions struct {
	// Config is the derived configuration (required); the fork owns a clone of it.
	Config *config.Config
	// StartAt is the start of the fork's clock; 0 inherits the base runtime's start.
	StartAt int64
	// Logger replaces the inherited logger when set.
	Logger *zap.Logger
	// AdmissionPairs, when set, replaces the pairs the fork admits (instrument ids); nil keeps the pairs of its
	// configuration.
	AdmissionPairs []int32
	// Context bounds the fork; nil derives from the base runtime's context, so stopping the base stops its forks.
	Context context.Context
}

// Fork derives an independent runtime from r for a back-test or data run with a different configuration (policy
// parameters, pairs, time range). The derivation semantics are explicit:
//
//	shared (owned by r or its session, never closed by the fork): venue sessions and markets, storage and the
//	  SID allocator, the instrument catalog with its synced market tables, leverage brackets and rule history
//	independent (built fresh, closed with the fork): core.State (cancellation, pair admission), clock, config
//	  snapshot, market/price state, strategy state, order state, wallets and ledger, scheduler, data sources
//
// The fork does not run the instrument sync again: SyncMarkets on it only resolves the instrument names of its own
// configuration against the shared catalog. Only plain runtimes without a local account owner, Hub bridge or
// fenced sender can be forked. The caller owns the fork's Shutdown; r must outlive its forks.
func (r *Runtime) Fork(opts ForkOptions) (*Runtime, error) {
	if r == nil || r.Process == nil {
		return nil, fmt.Errorf("runtime: nil runtime cannot be forked")
	}
	if opts.Config == nil {
		return nil, fmt.Errorf("runtime: fork requires a configuration")
	}
	// only a plain local composition can be forked: the fork composes its own localExec and AccountBook from the
	// options, it never shares the account owner, borrowed account, Hub port or fenced senders of the base
	if r.exec != nil && (r.exec.owner() != nil || r.exec.borrow() != nil || r.exec.bridge() != nil || r.exec.liveData() ||
		r.exec.holdsAccounts()) || r.built.FencedExecution != nil || r.built.HubOrderBridge != nil ||
		r.built.HubMarketData || r.built.AccountOwnerKey != nil || r.built.SharedExecution != nil {
		return nil, fmt.Errorf("runtime: a runtime with an account owner, Hub bridge or fenced sender cannot be forked")
	}
	if r.Markets.Len() > 0 && !r.symbolsSynced {
		return nil, fmt.Errorf("runtime: fork requires the markets to be synced first (SyncMarkets)")
	}
	// the catalog now outlives any single runtime: neither the base nor the fork may reset it on close
	r.symbolsShared.Store(true)
	catalog, err := datasource.RuntimeCatalogFromRegisteredSources()
	if err != nil {
		return nil, err
	}
	child := r.built
	child.Config = opts.Config
	child.Catalog = catalog
	child.SharedSymbols = r.Symbols
	child.KeepSymbols = false
	child.Context = opts.Context
	if child.Context == nil {
		child.Context = r.Context()
	}
	if opts.StartAt != 0 {
		child.StartAt = opts.StartAt
	}
	if opts.Logger != nil {
		child.Logger = opts.Logger
	} else if r.Core != nil {
		child.Logger = r.Core.Log()
	}
	child.ID = ""
	child.Markets = r.Markets
	child.Storage = r.Storage
	child.DataDir = r.Config.DataDir()
	child.StrategyDir = r.Config.StrategyDir()
	child.DisplayLocation = r.Config.Location()
	child.Scheduler = nil
	child.SchedulerBorrowed = false
	child.Dump = nil
	if !r.pairsFromConfig {
		child.Pairs = r.initialPairs
	} else {
		child.Pairs = nil
	}
	fork, err := r.Process.NewRuntime(child)
	if err != nil {
		return nil, err
	}
	// the catalog is synced: this resolves the instrument names of the fork's own configuration against it
	if _, syncErr := fork.SyncMarkets(child.Context); syncErr != nil {
		fork.Shutdown()
		return nil, syncErr
	}
	if opts.AdmissionPairs != nil {
		fork.Core.SetPairs(opts.AdmissionPairs, nil)
	}
	return fork, nil
}

// ForkDeps implements biz.Forker.
func (r *Runtime) ForkDeps(spec biz.ForkSpec) (*biz.RuntimeDeps, func(), error) {
	child, err := r.Fork(ForkOptions{Config: spec.Config, StartAt: spec.StartAt, Logger: spec.Logger, AdmissionPairs: spec.AdmissionPairs})
	if err != nil {
		return nil, nil, err
	}
	return child.BizDeps(), child.Shutdown, nil
}
