package strat

// JobEngine is the engine-facing method set of a StratJob: order-processing locks, queue draining, bar
// delivery, runtime binding and registry hooks. Strategy code never calls it; biz, runtime and opt reach it
// through StratJob.Eng. Keeping these methods off StratJob leaves the type with the strategy-author API only.
type JobEngine struct{ job *StratJob }

// Eng returns the engine-facing view of the job.
func (s *StratJob) Eng() JobEngine { return JobEngine{s} }

// Job returns the underlying job.
func (e JobEngine) Job() *StratJob { return e.job }
