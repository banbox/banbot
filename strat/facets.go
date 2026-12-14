package strat

// The author-facing surface of a StratJob is its most common calls (Enter, Exit, Data, Position and the run-mode
// and warm-up predicates) plus four facets that group the rest by purpose:
//
//	job.Orders()  order lists and counts, position queries, stop/take-profit updates
//	job.Feeds()   reference series, derived streams, fundamentals, scratch bar environments
//	job.Facts()   instrument and market facts: rules, calendar, continuous contracts, options, bonds
//	job.Wallet()  account equity, balance, drawdown and margin mode
//
// A facet is a value that holds the job pointer: it is created by an inlinable accessor, allocates nothing and
// costs the same as calling the method on the job directly.

// JobOrders is the order facet of a job (see StratJob.Orders).
type JobOrders struct{ j *StratJob }

// JobFeeds is the data-feed facet of a job (see StratJob.Feeds).
type JobFeeds struct{ j *StratJob }

// JobFacts is the instrument and market facts facet of a job (see StratJob.Facts).
type JobFacts struct{ j *StratJob }

// JobWallet is the account facet of a job (see StratJob.Wallet).
type JobWallet struct{ j *StratJob }

// Orders returns the order facet: CanOpen, List/Count/Lists/On order queries, PendingEntries/PendingExits, AvgPrice/AvgCost,
// SetStopLoss/SetTakeProfit and RollEntry.
func (s *StratJob) Orders() JobOrders { return JobOrders{s} }

// Feeds returns the data-feed facet: Ref/Env (other instruments), Derive, Fin/RefFin (fundamentals), TmpEnv.
func (s *StratJob) Feeds() JobFeeds { return JobFeeds{s} }

// Facts returns the facts facet: Rules, Cal, TradingDay, IsOpen, Exposure, Continuous/Mapped/RollPolicy/ContractSymbols,
// Option/OptionChain, Bond/YieldCurve.
func (s *StratJob) Facts() JobFacts { return JobFacts{s} }

// Wallet returns the account facet: Equity, Available, Drawdown, MarginMode.
func (s *StratJob) Wallet() JobWallet { return JobWallet{s} }
