package strat

// The entry funnel is a pure diagnostic of how far a run's strategies got towards an order: how many closed main
// bars reached a callback, how many of them were warm-up, how many entry requests the strategy made, how many were
// dropped or refused, and how often a reference series was not there yet. It only counts: nothing here reads or
// changes a decision, a price, an order or the order of any callback, so a run with the counters is order for order
// the run without them. The counters live in the engine state of the run (Host side) and are summed over all jobs,
// including jobs that rotated out of the pool; refusals by market rule keep their own, typed counters
// (State.RejectCounts).

// FunnelKind names one counter of the entry funnel.
type FunnelKind uint8

const (
	// FunnelMainBar counts closed main-timeframe bars delivered to the strategy (OnBar / OnData), warm-up bars included.
	FunnelMainBar FunnelKind = iota
	// FunnelWarmBar counts the delivered main bars that were warm-up bars (callbacks run, orders are dropped).
	FunnelWarmBar
	// FunnelDataEvent counts the side-input events (auxiliary timeframes, reference symbols, custom series) delivered to OnData.
	FunnelDataEvent
	// FunnelEnterCall counts Enter requests of the strategy, at the very start of the call: whatever stops the request later
	// (option validation, a planning job, a missing tag, a market rule) the request was made and is counted here.
	FunnelEnterCall
	// FunnelEnterWarm counts Enter requests dropped because the job was still in warm-up.
	FunnelEnterWarm
	// FunnelEnterErr counts Enter requests refused with an error before queueing (a missing tag, a bad size, a pre-check).
	FunnelEnterErr
	// FunnelEnterBadOpts counts Enter requests whose option list was invalid (conflicting sizes, a misplaced option, a bad
	// side): refused before a request existed. Every one is also counted in FunnelEnterCall and FunnelEnterErr.
	FunnelEnterBadOpts
	// FunnelRefMiss counts Feeds().Env lookups that found no environment (the reference series has no bar yet or does not exist).
	FunnelRefMiss
	// FunnelAuxDropped counts the orders a strategy queued in an auxiliary callback (Info/Trades/Depth/Live, OnWs*) that did
	// not process them with ProcessJobOrders: the queued request is dropped, so the strategy trades less than it is written to.
	FunnelAuxDropped
	// FunnelKinds is the number of kinds.
	FunnelKinds
)

// EntryFunnel is the sum of the counters of a run; the JSON keys are the report's `entryFunnel` object.
type EntryFunnel struct {
	MainBars    int64 `json:"mainBars"`
	WarmBars    int64 `json:"warmBars"`
	DataEvents  int64 `json:"dataEvents"`
	EnterCalls  int64 `json:"enterCalls"`
	EnterWarm   int64 `json:"enterWarm"`
	EnterErrors int64 `json:"enterErrors"`
	// EnterBadOpts is the part of EnterErrors that failed option validation (before any request was built).
	EnterBadOpts int64 `json:"enterBadOpts,omitempty"`
	RefMissing   int64 `json:"refMissing"`
	// AuxOrdersDropped is the number of orders queued in auxiliary callbacks without ProcessJobOrders (dropped).
	AuxOrdersDropped int64 `json:"auxOrdersDropped,omitempty"`
}

// FunnelFromCounts builds the sum from the per-kind counters.
func FunnelFromCounts(c [FunnelKinds]int64) EntryFunnel {
	return EntryFunnel{MainBars: c[FunnelMainBar], WarmBars: c[FunnelWarmBar], DataEvents: c[FunnelDataEvent],
		EnterCalls: c[FunnelEnterCall], EnterWarm: c[FunnelEnterWarm], EnterErrors: c[FunnelEnterErr], EnterBadOpts: c[FunnelEnterBadOpts], RefMissing: c[FunnelRefMiss], AuxOrdersDropped: c[FunnelAuxDropped]}
}

// FunnelHost is the optional Host extension that records the entry funnel; a Host without it counts nothing.
type FunnelHost interface {
	CountFunnel(kind FunnelKind)
}

// funnelHost is the job's counter, nil when the job has no Host or the Host does not record the funnel.
func (s *StratJob) funnelHost() FunnelHost {
	h, _ := s.host().(FunnelHost)
	return h
}

// countFunnel records one event of kind; a job without a Host (an inspection job, a test literal) counts nothing.
func (s *StratJob) countFunnel(kind FunnelKind) {
	if h := s.funnelHost(); h != nil {
		h.CountFunnel(kind)
	}
}

// countEnterCall records one Enter request (and, in warm-up, that it is dropped by design) and reports the warm-up flag.
func (s *StratJob) countEnterCall() {
	if s.funnelHost() == nil {
		return
	}
	s.countFunnel(FunnelEnterCall)
	if s.IsWarmUp() {
		s.countFunnel(FunnelEnterWarm)
	}
}
