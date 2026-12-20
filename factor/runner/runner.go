// Package runner assembles archival replay without exchange or global-runtime
// dependencies. Sinks own account execution; one runner owns factor state.
package runner

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"github.com/banbox/banbot/internal/fsroot"
	"sort"

	"github.com/banbox/banbot/execution/ledger"
	faccount "github.com/banbox/banbot/factor/account"
	"github.com/banbox/banbot/factor/backtest"
	fcore "github.com/banbox/banbot/factor/core"
	"github.com/banbox/banbot/factor/expr"
	finput "github.com/banbox/banbot/factor/input"
	finputs "github.com/banbox/banbot/factor/inputs"
	fportfolio "github.com/banbox/banbot/factor/portfolio"
	"github.com/banbox/banbot/factor/research"
	"github.com/banbox/banbot/factor/screen"
	"github.com/banbox/banbot/market/calendar"
	"github.com/banbox/banexg/utils"
)

type Mode string

const (
	Research Mode = "research"
	Weights  Mode = "weights"
	Events   Mode = "events"
	Trade    Mode = "trade"
)

type PriceStream struct{ Source, TimeFrame, Field string }

// Config is the replay/live run configuration. Each stage owns one embedded
// sub-struct and receives only that slice: InputConfig (archive/storage
// replay input and side sources), DecisionConfig (definition, decision
// cadence, execution window, PIT rules), AccountConfig (strategy/account
// identity, capital and paper execution units) and OutputConfig (manifest,
// artifact path, bounded retention). Embedded fields are promoted, so a field
// is read as c.Chunks as well as c.InputConfig.Chunks; each sub-struct validates
// itself (see validate.go, live_validate.go).
type Config struct {
	Mode           Mode
	InputConfig    `mapstructure:",squash"`
	DecisionConfig `mapstructure:",squash"`
	AccountConfig  `mapstructure:",squash"`
	OutputConfig   `mapstructure:",squash"`
	// Observers collects state of strategy builders created for this run (see RunObservers).
	Observers *RunObservers `json:"-"`
	// Registry resolves definitions, portfolio builders and policies; nil selects Default().
	Registry *Registry `json:"-"`
	// AllocationDefaulted records that the portfolio's Allocation block was filled by the policy defaults
	// (ResolvePolicy) and not written by the user: a custom builder's weights are then kept as the ideal weights.
	AllocationDefaulted bool `json:"-" mapstructure:"-"`
}

// InputConfig describes where a run reads its data: archive chunks or a
// historical storage input, the price/funding/option/terminal sources, the
// snapshot spec and the point-in-time universe, fundamentals and membership.
type InputConfig struct {
	Chunks []finput.Chunk
	// Files is the data directory root the file paths of the run (Chunks and OutputConfig.ArtifactPath) are
	// confined to. Only the host sets it (the type is internal to the engine); a configuration that names a path
	// without one is rejected by Run, RunMany and WriteRunArtifact.
	Files                    fsroot.Grant                                        `json:"-" mapstructure:"-"`
	HistoricalInput          finput.HistoricalInputFactory                       `json:"-"`
	ObserveBatch             func(context.Context, finput.HistoricalBatch) error `json:"-"`
	Snapshot                 fcore.SnapshotSpec
	Prices                   PriceStream
	FundingSource            string
	OptionExpirySource       string
	TerminalSettlementSource string
	SourceEventDecisions     bool
	// UnavailableSymbols (BtFeatureLevel 11): pool symbols the engine left out of this run because they have no stored
	// data inside its window (symbol -> reason). A pairs strategy skips the pairs that use them instead of failing.
	UnavailableSymbols map[string]string `json:"-"`
	// RollingUniverse configures point-in-time rolling liquidity universe reconstitution over the candidate superset.
	RollingUniverse *finputs.RollingUniverseConfig `json:",omitempty"`
	// Fin supplies the fundamentals timelines of Fin leaves. When it is nil and the plan reads fundamentals,
	// FinLoader loads them once before the first decision (a replay loads its whole window; live keeps a
	// factor.FinStore that Live.RefreshFundamentals reloads).
	Fin       fcore.FinSource   `json:"-"`
	FinLoader finputs.FinLoader `json:"-"`
	// Membership supplies as-of group membership: member leaves, sector schemes and the universe group filter.
	Membership    fcore.MembershipSource `json:"-"`
	timeline      *replayTimeline
	timelineIndex int
}

// DecisionConfig selects the decision definition and its cadence: the plan or
// definition name, expressions, combination, portfolio builder, decision
// interval, latency/expiry windows and the PIT universe-reduction rules.
type DecisionConfig struct {
	Definition  string
	Expressions *expr.Spec `json:"expressions,omitempty"`
	// Screen is the stock-selection funnel (factor/screen) of an expressions policy: its conditions and ranking
	// compile into the plan as extra output columns, and every decision narrows the Investable and Tradable pools
	// to the instruments the funnel keeps before the portfolio is built.
	Screen              *screen.Definition `json:"screen,omitempty"`
	ComputationGroup    *ComputationGroup  `json:"-"`
	ComputationContext  ComputationContext
	Plan                *fcore.Plan                                               `json:"-"`
	PortfolioBuilder    PortfolioBuilder                                          `json:"-"`
	PolicyContext       func(context.Context, *fportfolio.PortfolioContext) error `json:"-"`
	Factor              research.MomentumVolConfig
	Combo               research.ComboSpec
	DecisionInterval    int64
	DecisionDelayMS     int64
	LatencyMS, ExpiryMS int64
	// GridCalendar is the reference calendar of the decision grid (see fcore.GridClock): decisions fall on the
	// ends of the bars of DecisionInterval on this calendar. nil or an around-the-clock calendar selects the
	// epoch grid (UTC-aligned buckets). GridCalendarID names it for run identity and diagnostics.
	GridCalendar   *calendar.Calendar `json:"-"`
	GridCalendarID string             `json:",omitempty"`
	LabelWaitMS    int64
	// PITMinUniverseRatio (067): weights-mode decisions drop instruments without input at the grid and go on, as
	// long as >= this share (default 0.5, min 2 names) of the Investable universe remains; < 0 disables the PIT
	// reduction (old behaviour: skip the whole decision).
	PITMinUniverseRatio float64 `json:",omitempty"`
	// PITDelistPenaltyBps (071): extra adverse penalty (bp of notional) when a held instrument drops out of the PIT
	// universe; refunded and replaced by the worse-of-gap rule if its data later resumes. 0 = default 100, <0 = off.
	PITDelistPenaltyBps float64 `json:",omitempty"`
	// PITPairs (070): statarb pair legs (SIDs). Set explicitly or derived from the registered pairs strategy. In
	// pairs mode the PIT decision is per pair: a pair with a missing leg is closed and paused, the others go on,
	// and the "universe too small" fallback does not apply.
	PITPairs [][2]int32 `json:",omitempty"`
}

// AccountConfig carries the strategy/account identity, capital and the paper
// execution units a run is accounted against.
type AccountConfig struct {
	Execution             faccount.ExecutionConfig
	StrategyID, AccountID string
	InitialNAV            float64
	AccountInitialNAV     float64
	// SpotSIDs identifies unleveraged spot SIDs when Execution.Instruments is omitted (e.g. Weights mode).
	// Spot SIDs prohibit short positions and never accrue perpetual funding.
	SpotSIDs []int32 `json:",omitempty"`
}

// OutputConfig bounds what a run retains and where it writes.
type OutputConfig struct {
	Manifest               research.ManifestSpec
	ArtifactPath           string
	MaxRecords, MaxPending int
	// Panel selects the research panel rows ("" or "all": one row per instrument and column at every decision,
	// "none": no panel rows; events, run.json Summary and every ledger number are unaffected).
	Panel string `json:",omitempty"`
	// ResearchQuantiles is the number of factor-value buckets of the evaluation (0 = research.AnalysisQuantiles).
	// ResearchLags are the decisions of execution delay to scan, ResearchGroup names the DataSeries field that
	// groups the instruments. They change only the evaluation report: not the strategy, its hash or the run identity,
	// and a live run ignores them.
	ResearchQuantiles int            `json:",omitempty"`
	ResearchLags      []int          `json:",omitempty"`
	ResearchGroup     *ResearchGroup `json:",omitempty"`
}

// Sink must persist/idempotently coordinate targets before returning success.
// Quotes are visible at now; no future candle ranges are provided.
type Sink interface {
	ProcessSnapshot(context.Context, *fportfolio.TargetPortfolio, map[int32]backtest.Quote, int64) error
}

// BudgetSource supplies reconciled strategy NAV for account-backed modes.
type BudgetSource interface {
	StrategyNAV(context.Context, int64) (float64, error)
}
type StateSource interface {
	StrategyState(context.Context, int64) (backtest.State, error)
}
type QuoteObserver interface {
	ObserveQuote(context.Context, int32, backtest.Quote, int64) error
}
type FundingObserver interface {
	ObserveFunding(context.Context, backtest.Funding, int64) error
}
type Output interface {
	Decision(fcore.Frame, *fportfolio.TargetPortfolio, []fportfolio.Diagnostic) error
	Evaluation(research.Report) error
	Executed(*fportfolio.TargetPortfolio, backtest.State, int64) error
}

// NavOutput is an optional Output extension: Nav receives the mark-to-market strategy state at every decision
// time (weights mode), so consumers get an equity curve that is valued every decision period instead of only at
// executed rebalances.
type NavOutput interface {
	Nav(state backtest.State, at int64) error
}
type Result struct {
	Engine, StrategyID, AccountID                                      string
	TargetsAccepted                                                    int
	Fills                                                              int
	AccountFills                                                       int
	Account                                                            *ledger.AccountSnapshot
	Decisions, Executions, Skipped, Incomplete, Unresolved             int
	ManifestID, StrategyHash                                           string
	Book                                                               backtest.State
	Summary                                                            map[string]map[string]research.SeriesSummary
	Manifest                                                           research.ManifestSpec
	NodeCount, MaxRawRecords, MaxPendingEvaluations, MaxRetainedValues int
	NodeUpdates                                                        map[string]uint64
	UnresolvedByHorizon                                                map[string]int     `json:",omitempty"`
	IncompleteStreams                                                  []IncompleteStream `json:",omitempty"`
	// 067 point-in-time universe: instruments whose input stream was missing at a decision grid (data ended /
	// delisted / hole) are dropped from that decision's universe instead of voiding the whole decision.
	// UniverseDrops = cumulative dropped instrument-decisions; DelistExits = positions closed at their last
	// valid mark because the instrument dropped out while held (weights ledger).
	UniverseDrops         int `json:",omitempty"`
	UniverseDropDecisions int `json:",omitempty"`
	DelistExits           int `json:",omitempty"`
	// Issues are structured findings about the run (severity, code, path): a decision grid the data does not follow
	// (factor_grid_misaligned, error: the run is then reported incomplete) or follows only partly.
	Issues []research.Issue `json:",omitempty"`
	// 070: pairs mode periods in which every pair was paused (a leg missing); not counted in Incomplete.
	PausedPeriods int `json:",omitempty"`
	// 071: cumulative adverse cost of PIT exits (recovered gaps: adjustment to the worse price; delist: penalty).
	PITGapLoss, PITDelistLoss float64
	// UniverseNominal is the Investable universe size before PIT reduction (avg effective size =
	// UniverseNominal - UniverseDrops/UniverseDecisions).
	UniverseNominal, UniverseDecisions int                `json:",omitempty"`
	DroppedBySID                       map[int32]int      `json:",omitempty"`
	UniverseDropLog                    []UniverseDropItem `json:",omitempty"`

	// Attribution (weights mode): long / short leg PnL, costs, exposure and top instruments, see Attribution.
	Attribution *Attribution `json:",omitempty"`
	// Pairs (RegisterPairs / RegisterRollingPairs strategies): one result per pair, see PairResult. PairsGrossPnL is the sum of the
	// pairs' PnL (fraction of the initial NAV, no costs, decision-time prices); PairsNAVReturn is the Book's
	// NAV change over the initial NAV; PairsResidual = PairsNAVReturn - PairsGrossPnL, i.e. costs (fees, slippage,
	// funding, PIT exits) plus the execution approximation (later fill prices, weight drift between decisions).
	Pairs                                        []PairResult `json:",omitempty"`
	PairsGrossPnL, PairsNAVReturn, PairsResidual float64      `json:",omitempty"`
	// AllPairsUnavailable: every pair of the run was skipped (a leg without data in the window); the run ends normally
	// with no trades and a flat equity curve (BtFeatureLevel 11).
	AllPairsUnavailable bool `json:",omitempty"`
	// Bankruptcy (BtFeatureLevel 12): the strategy NAV reached <= 0 at a decision (weights mode); positions were closed at
	// the last marks, NAV is 0 from LiquidatedAtMS and no further decision was taken. LiquidatedNAV is the NAV before the
	// write-off (<= 0). The report layer carries the zero NAV to the end of the run window.
	Liquidated       bool    `json:",omitempty"`
	LiquidatedAtMS   int64   `json:",omitempty"`
	LiquidatedCause  string  `json:",omitempty"`
	LiquidatedReason string  `json:",omitempty"`
	LiquidatedNAV    float64 `json:",omitempty"`
	// WindowEndMS is the end of the last chunk of the run window, written only with Liquidated so the report layer can
	// carry the zero NAV to the end of the window.
	WindowEndMS int64 `json:",omitempty"`
}

// UniverseDropItem is one decision's PIT universe reduction (bounded log, see maxUniverseDropLog).
type UniverseDropItem struct {
	GridTime int64
	Dropped  []int32
	Exited   []int32 `json:",omitempty"`
}

const maxUniverseDropLog = 2000

type evaluation struct {
	label             research.LabelSpec
	frame             fcore.Frame
	universe          fcore.Universe
	begin, end        map[int32]backtest.Quote
	weights, previous map[int32]float64
	deadline          int64
	previousColumns   map[string]map[int32]fcore.Numeric
	// lagged and groups are captured at the decision and never mutated afterwards
	lagged []research.LaggedColumns
	groups map[int32]string
}

func (c AccountConfig) isSpotSID(sid int32) bool {
	if inst, ok := c.Execution.Instruments[sid]; ok && inst.IsSpot() {
		return true
	}
	for _, s := range c.SpotSIDs {
		if s == sid {
			return true
		}
	}
	return false
}

func (c AccountConfig) SpotSIDList() []int32 {
	seen := make(map[int32]bool, len(c.SpotSIDs))
	var out []int32
	for _, sid := range c.SpotSIDs {
		if sid > 0 && !seen[sid] {
			seen[sid] = true
			out = append(out, sid)
		}
	}
	for sid, inst := range c.Execution.Instruments {
		if sid > 0 && inst.IsSpot() && !seen[sid] {
			seen[sid] = true
			out = append(out, sid)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

func windowEndMS(chunks []finput.Chunk) int64 {
	if len(chunks) == 0 {
		return 0
	}
	return chunks[len(chunks)-1].To
}
func withSpread(q backtest.Quote, values map[string]any) backtest.Quote {
	bid, ask := fcore.Number(values, "bid"), fcore.Number(values, "ask")
	if bid.Validity == fcore.Valid && ask.Validity == fcore.Valid {
		q.Bid, q.Ask = bid.Value, ask.Value
	}
	return q
}
func runAssumptions(c Config) (string, error) {
	e := c.Execution
	e.StorePath = ""
	e.SenderLeaseDir = ""
	e.HistoryPath = ""
	ranges := make([][2]int64, len(c.Chunks))
	for i, ch := range c.Chunks {
		ranges[i] = [2]int64{ch.From, ch.To}
	}
	body, err := json.Marshal(struct {
		Prices                                                      PriceStream
		FundingSource, OptionExpirySource, TerminalSettlementSource string
		SourceEventDecisions                                        bool
		DecisionSource, DecisionTimeFrame                           string
		InitialNAV                                                  float64
		ExpiryMS, LabelWaitMS                                       int64
		ReceptionReplay                                             bool
		Ranges                                                      [][2]int64
		Execution                                                   faccount.ExecutionConfig
		GridCalendar                                                string `json:",omitempty"`
	}{c.Prices, c.FundingSource, c.OptionExpirySource, c.TerminalSettlementSource, c.SourceEventDecisions, c.Factor.Source, c.Factor.TimeFrame, c.InitialNAV, c.ExpiryMS, c.LabelWaitMS, c.Snapshot.ReplayTime != 0, ranges, e, c.GridCalendarID})
	if err != nil {
		return "", err
	}
	hash := sha256.Sum256(body)
	return hex.EncodeToString(hash[:]), nil
}
func requirements(plan *fcore.Plan, spec fcore.SnapshotSpec, at int64) ([]fcore.Requirement, error) {
	u := spec.Universe
	baseIDs := append(append([]int32{}, u.Reference...), u.Investable...)
	if !spec.TrackedQuotesOnly && len(u.Tracked) > 0 {
		baseIDs = append(baseIDs, u.Tracked...)
	}
	sort.Slice(baseIDs, func(i, j int) bool { return baseIDs[i] < baseIDs[j] })
	out := []fcore.Requirement{}
	for _, in := range plan.ScopedInputs() {
		sids := make([]int32, 0, len(baseIDs)+len(in.RefSymbols))
		if in.AllAssets {
			sids = append(sids, baseIDs...)
		}
		for _, sym := range in.RefSymbols {
			refSID, ok := spec.ResolveSymbolSID(sym)
			if !ok {
				return nil, fmt.Errorf("factor: reference symbol %q missing from snapshot SIDMap", sym)
			}
			sids = append(sids, refSID)
		}
		sort.Slice(sids, func(i, j int) bool { return sids[i] < sids[j] })
		seen := map[int32]bool{}
		for _, sid := range sids {
			if seen[sid] {
				continue
			}
			seen[sid] = true
			out = append(out, fcore.Requirement{
				SID:        sid,
				Source:     in.Source,
				TimeFrame:  in.TimeFrame,
				EventTime:  at,
				AsOfLatest: in.AsOfLatest,
				MaxAge:     in.MaxAge,
			})
		}
	}
	return out, nil
}
func copyQuotes(src map[int32]backtest.Quote) map[int32]backtest.Quote {
	dst := make(map[int32]backtest.Quote, len(src))
	for k, v := range src {
		dst[k] = v
	}
	return dst
}

// barGridOrigin is the offset (ms) at which bars of the given length close, relative to the epoch. It is 0 for every
// timeframe up to 1d and for hour/day multiples that divide the epoch evenly; multi-day buckets use the time-series
// engine's alignment origins (utils.GetTfAlignOrigin), so decision grids land on the aggregated bars' close times.
func barGridOrigin(intervalMS int64) int64 {
	if intervalMS < 1000 || intervalMS%1000 != 0 {
		return 0
	}
	_, offsetSecs := utils.GetTfAlignOrigin(int(intervalMS / 1000))
	return int64(offsetSecs) * 1000
}

// gridClock is the decision grid of the run. anchor is where an epoch grid starts (a chunk's start, or the
// origin of multi-day buckets); a session calendar ignores it: the grid is where the calendar's bars end.
func (c Config) gridClock(anchor int64) fcore.GridClock {
	if !c.GridCalendar.Full() {
		return fcore.CalendarClock(c.DecisionInterval, c.GridCalendar)
	}
	if origin := barGridOrigin(c.DecisionInterval); origin != 0 {
		anchor = origin // multi-day bars (3d, 1w ...) close on the engine's own origin, not on epoch multiples
	}
	return fcore.EpochClock(c.DecisionInterval, anchor)
}

// GridClock is the decision grid of a live run: the epoch grid has no run-start anchor there.
func (c Config) GridClock() fcore.GridClock { return c.gridClock(0) }

// InputRules derives what an input needs from the run configuration.
func (c Config) InputRules() finput.Rules {
	return finput.Rules{
		Snapshot: c.Snapshot, MaxRecords: c.MaxRecords,
		AllSources:           c.ObserveBatch != nil || c.timeline != nil && c.timeline.allSourceEvents,
		SourceEventDecisions: c.SourceEventDecisions, RequiredFundingStream: c.Manifest.Costs.FundingPolicy == "required-stream",
		FundingSource: c.FundingSource, FactorSource: c.Factor.Source, FactorTimeFrame: c.Factor.TimeFrame, PriceSource: c.Prices.Source,
		OptionExpirySource: c.OptionExpirySource, TerminalSettlementSource: c.TerminalSettlementSource,
		DecisionInterval: c.DecisionInterval, DecisionDelayMS: c.DecisionDelayMS,
		IsOption: func(sid int32) bool { return c.Execution.Instruments[sid].IsOption() }, IsSpot: c.isSpotSID,
	}
}
