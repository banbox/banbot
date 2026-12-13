package strat

import (
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/derive"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banexg"
	ta "github.com/banbox/banta"
)

// Host is what the strategy SDK reads from the engine that runs a job (strat/engine.State implements it). The SDK
// never imports the engine: a job reaches the registries, the account views and the other per-runtime services only
// through this port, so strategy-facing code stays independent of how the engine stores them. A job without a Host
// (an inspection job, a literal in a test) works with neutral values.
type Host interface {
	// Handles bound to the runtime; ConfigView and Accounts are read on demand because they may be bound after the job.
	ConfigView() *config.Config
	AccountBook() *rtenv.AccountBook
	SymbolCatalog() *catalog.Catalog
	CoreState() *core.State
	// DefaultAccount is the account of jobs that do not name one, "" when the runtime has none.
	DefaultAccount() string
	// AccountMetrics reads the live equity of an account; the zero value when no reader is bound.
	AccountMetrics(account string) AccountMetrics
	// ObserveEquity raises the account's high-water mark by equity and returns the mark.
	ObserveEquity(account string, equity float64) float64
	// PeakEquity returns the account's high-water mark.
	PeakEquity(account string) float64
	// AccountBridge is the ledger view bound by the composition root, nil when none.
	AccountBridge() AccountBridge
	// AddFailOpen counts one refused entry of an account by reason tag.
	AddFailOpen(account, tag string)
	// CountReject counts one refused request of a symbol by reason code.
	CountReject(symbol, reason string)
	// ObservesRequests reports whether an order request observer is installed; ObserveRequest hands it a resolved request.
	ObservesRequests() bool
	ObserveRequest(job *StratJob, entry *EnterReq, exit *ExitReq, orders []*ormo.InOutOrder, rejection string)
	// MappedOf is the contract in effect of a continuous instrument, nil when unknown.
	MappedOf(sid int32) *orm.Instrument
	// Exchange is the exchange serving an instrument, nil when unknown.
	Exchange(ins *orm.Instrument) banexg.BanExchange
	// TmpEnv returns the job's scratch bar environment of key, creating it with fresh; SetTmpEnv replaces it.
	TmpEnv(key EnvKey, fresh func() *ta.BarEnv) *ta.BarEnv
	SetTmpEnv(key EnvKey, env *ta.BarEnv)
	// InlineDerived returns the compiled derived declaration of an inline expression, compiling it once per key.
	InlineDerived(key string, spec *derive.Spec) *DataSub
	// FinStore is the fundamentals timelines of the runtime; RunEndMS is the last time a back-test asks about.
	FinStore() *FinStore
	FinRunEndMS() int64
	// BondLoader replaces the stored-terms reader of Bond, nil for the default.
	BondLoader() func(ins *orm.Instrument) (BondFacts, bool, error)
}
