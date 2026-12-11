// Package runner assembles archival replay without exchange or global-runtime
// dependencies. Sinks own account execution; one runner owns factor state.
package runner

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/execution"
	"github.com/banbox/banbot/factor"
	"github.com/banbox/banbot/factor/backtest"
	"github.com/banbox/banbot/factor/expr"
	"github.com/banbox/banbot/factor/research"
	"github.com/banbox/banexg/utils"
	"io"
	"os"
	"sort"
)

type Mode string

const (
	Research Mode = "research"
	Weights  Mode = "weights"
	Events   Mode = "events"
	Trade    Mode = "trade"
)

type Chunk struct {
	Path     string
	From, To int64
}
type PriceStream struct{ Source, TimeFrame, Field string }
type Config struct {
	ArtifactPath            string
	Definition              string
	Expressions             *expr.Spec        `json:"expressions,omitempty"`
	ComputationGroup        *ComputationGroup `json:"-"`
	ComputationContext      ComputationContext
	Execution               ExecutionConfig
	Plan                    *factor.Plan                                          `json:"-"`
	PortfolioBuilder        PortfolioBuilder                                      `json:"-"`
	PolicyContext           func(context.Context, *factor.PortfolioContext) error `json:"-"`
	PolicySIDMappingVersion string                                                `json:",omitempty"`
	Mode                    Mode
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
	// SpotSIDs identifies unleveraged spot SIDs when Execution.Instruments is omitted (e.g. Weights mode).
	// Spot SIDs prohibit short positions and never accrue perpetual funding.
	SpotSIDs []int32 `json:",omitempty"`
	// UnavailableSymbols (BtFeatureLevel 11): pool symbols the engine left out of this run because they have no stored
	// data inside its window (symbol -> reason). A pairs strategy skips the pairs that use them instead of failing.
	UnavailableSymbols                                 map[string]string `json:"-"`
	Chunks                                             []Chunk
	HistoricalInput                                    HistoricalInputFactory                       `json:"-"`
	ObserveBatch                                       func(context.Context, HistoricalBatch) error `json:"-"`
	MaxRecords, MaxPending                             int
	DecisionInterval, LatencyMS, ExpiryMS, LabelWaitMS int64
	DecisionDelayMS                                    int64
	Snapshot                                           factor.SnapshotSpec
	Factor                                             research.MomentumVolConfig
	Combo                                              research.ComboSpec
	Manifest                                           research.ManifestSpec
	StrategyID, AccountID                              string
	InitialNAV                                         float64
	AccountInitialNAV                                  float64
	timeline                                           *replayTimeline
	timelineIndex                                      int
	Prices                                             PriceStream
	FundingSource                                      string
	OptionExpirySource                                 string
	TerminalSettlementSource                           string
	SourceEventDecisions                               bool
	// Panel selects the research panel rows ("" or "all": one row per instrument and column at every decision,
	// "none": no panel rows; events, run.json Summary and every ledger number are unaffected).
	Panel string `json:",omitempty"`
	// RollingUniverse configures point-in-time rolling liquidity universe reconstitution over the candidate superset.
	RollingUniverse *factor.RollingUniverseConfig `json:",omitempty"`
	// Fin supplies the fundamentals timelines of Fin leaves. When it is nil and the plan reads fundamentals,
	// FinLoader loads them once before the first decision (a replay loads its whole window; live keeps a
	// factor.FinStore that Live.RefreshFundamentals reloads).
	Fin       factor.FinSource `json:"-"`
	FinLoader factor.FinLoader `json:"-"`
	// Membership supplies as-of group membership: member leaves, sector schemes and the universe group filter.
	Membership factor.MembershipSource `json:"-"`
	// observe collects state of strategy builders created for this run (see runObservers).
	observe *runObservers
}

// Sink must persist/idempotently coordinate targets before returning success.
// Quotes are visible at now; no future candle ranges are provided.
type Sink interface {
	ProcessSnapshot(context.Context, *factor.TargetPortfolio, map[int32]backtest.Quote, int64) error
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
	Decision(factor.Frame, *factor.TargetPortfolio, []factor.Diagnostic) error
	Evaluation(research.Report) error
	Executed(*factor.TargetPortfolio, backtest.State, int64) error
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
	Account                                                            *execution.AccountSnapshot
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
	frame             factor.Frame
	universe          factor.Universe
	begin, end        map[int32]backtest.Quote
	weights, previous map[int32]float64
	deadline          int64
	previousColumns   map[string]map[int32]factor.Numeric
}

func (c Config) isSpotSID(sid int32) bool {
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

func (c Config) spotSIDList() []int32 {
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

func Run(ctx context.Context, c Config, sink Sink, out Output) (result Result, runErr error) {
	result.Engine, result.StrategyID, result.AccountID = "factor", c.StrategyID, c.AccountID
	c.Snapshot = factor.CloneSnapshotSpec(c.Snapshot)
	c.Snapshot.TrackedQuotesOnly = true
	inputDigest := newInputDigester(c.HistoricalInput != nil && c.ObserveBatch == nil)
	incompleteIndexes := make(map[factor.StreamKey]int)
	defer func() {
		sort.Slice(result.IncompleteStreams, func(i, j int) bool {
			a, b := result.IncompleteStreams[i].StreamKey, result.IncompleteStreams[j].StreamKey
			if a.SID != b.SID {
				return a.SID < b.SID
			}
			if a.Source != b.Source {
				return a.Source < b.Source
			}
			return a.TimeFrame < b.TimeFrame
		})
		digestBytes, digestErr := inputDigest.Finish()
		if runErr == nil {
			runErr = digestErr
		}
		if c.HistoricalInput != nil && result.Manifest.Currency != "" {
			ref := research.SnapshotReference{ID: c.HistoricalInput.Identity(), AdjustmentVersion: c.Snapshot.AdjustmentVersion, Schemas: c.Snapshot.Schemas, SourceVersions: c.Snapshot.SourceVersions}
			if runErr == nil {
				ref.ContentDigest = hex.EncodeToString(digestBytes)
			}
			result.Manifest.Snapshots = append(result.Manifest.Snapshots, ref)
			result.ManifestID = ""
			if runErr == nil {
				manifest, err := research.BuildManifest(result.Manifest)
				if err != nil {
					runErr = errors.Join(runErr, err)
				} else {
					result.Manifest, result.ManifestID = manifest.Spec(), manifest.ID()
				}
			}
		}
		if paper, ok := sink.(*AccountSink); ok && paper.Paper != nil {
			result.AccountFills = paper.Paper.Metrics().Fills
			result.Fills = paper.Paper.StrategyFillCount(execution.StrategyID(c.StrategyID))
		}
		artifact := makeRunArtifact(result, runErr)
		if c.ArtifactPath != "" {
			runErr = errors.Join(runErr, WriteRunArtifact(c.ArtifactPath, artifact))
		}
		if writer, ok := out.(RunArtifactOutput); ok {
			outputErr := writer.RunFinished(makeRunArtifact(result, runErr))
			runErr = errors.Join(runErr, outputErr)
			if outputErr != nil && c.ArtifactPath != "" {
				runErr = errors.Join(runErr, WriteRunArtifact(c.ArtifactPath, makeRunArtifact(result, runErr)))
			}
		}
	}()
	if err := ctx.Err(); err != nil {
		return result, err
	}
	if err := ValidateReplayConfig(c, sink == nil); err != nil {
		return result, err
	}
	var prepareErr error
	// A Config prepared by the caller (PreparePortfolioConfig) already carries the observers its builder reports to.
	if c.observe == nil {
		c.observe = &runObservers{}
	}
	c, prepareErr = PreparePortfolioConfig(c)
	if prepareErr == nil && c.observe != nil && c.observe.reset != nil {
		c.observe.reset() // result bookkeeping is per Run even when a prepared Config is run again
	}
	if prepareErr != nil {
		return result, prepareErr
	}
	if c.HistoricalInput != nil {
		c.Chunks = c.HistoricalInput.Ranges()
	}
	if len(c.Chunks) == 0 {
		return result, errors.New("runner: replay input is required")
	}
	if c.Mode == Events && sink == nil {
		paper, cleanup, err := NewPaperSink(ctx, c)
		if err != nil {
			return result, err
		}
		sink = paper
		defer func() { runErr = errors.Join(runErr, cleanup()) }()
	}
	if (c.Mode == Trade || c.Mode == Events) && sink == nil {
		return result, errors.New("runner: events/trade require an account execution sink")
	}
	if c.Mode == Trade || c.Mode == Events {
		if _, ok := sink.(BudgetSource); !ok {
			return result, errors.New("runner: account execution requires reconciled strategy NAV")
		}
		if _, ok := sink.(StateSource); !ok {
			return result, errors.New("runner: account execution requires reconciled strategy state")
		}
	}
	if (c.Mode == Trade || c.Mode == Events) && isStreamFundingPolicy(c.Manifest.Costs.FundingPolicy) {
		if _, ok := sink.(FundingObserver); !ok {
			return result, errors.New("runner: account execution requires funding reconciliation")
		}
	}
	var labelSpec research.LabelSpec
	if len(c.Manifest.Labels) > 0 {
		labelSpec = c.Manifest.Labels[0]
	}
	plan, combo, err := compileDecision(c)
	if err != nil {
		return result, err
	}
	c.Manifest.ExecutionMode = string(c.Mode)
	c.Manifest.LatencyAssumption = fmt.Sprintf("visibility cutoff=grid+%dms; observable-event-after-decision+%dms; no OHLC reconstruction", c.DecisionDelayMS, c.LatencyMS)
	if c.SourceEventDecisions {
		c.Manifest.LatencyAssumption = fmt.Sprintf("closed source-event grid=%s/%s; decision at publication/receipt; observable-event-after-decision+%dms; no synthetic periodic decisions", c.Factor.Source, c.Factor.TimeFrame, c.LatencyMS)
	}
	assumptions, err := runAssumptions(c)
	if err != nil {
		return result, err
	}
	c.Manifest.LatencyAssumption += "; replay-config=" + assumptions
	// Archive fingerprints belong to run lineage, outside strategy identity.
	for _, chunk := range c.Chunks {
		if c.HistoricalInput != nil {
			break
		}
		f, err := os.Open(chunk.Path)
		if err != nil {
			return result, err
		}
		h := sha256.New()
		_, err = io.Copy(h, f)
		closeErr := f.Close()
		if err != nil {
			return result, err
		}
		if closeErr != nil {
			return result, closeErr
		}
		digest := hex.EncodeToString(h.Sum(nil))
		c.Manifest.Snapshots = append(c.Manifest.Snapshots, research.SnapshotReference{ID: digest, ContentDigest: digest, AdjustmentVersion: c.Snapshot.AdjustmentVersion, Schemas: c.Snapshot.Schemas, SourceVersions: c.Snapshot.SourceVersions})
	}
	if c.Fin, err = resolveFinSource(ctx, c, plan, false); err != nil {
		return result, err
	}
	engine, err := newDecisionEngine(c, plan, combo)
	if err != nil {
		return result, err
	}
	defer engine.close()
	result.ManifestID = engine.manifest.ID()
	result.StrategyHash = engine.manifest.StrategyHash()
	result.Manifest = engine.manifest.Spec()
	rolling, err := newRunnerRollingUniverse(c, plan)
	if err != nil {
		return result, err
	}
	var book *backtest.Book
	if c.Mode == Weights {
		book, err = backtest.NewBook(c.InitialNAV)
		if err != nil {
			return result, err
		}
		book.SetSpotSIDs(c.spotSIDList()...)
		if !isStreamFundingPolicy(c.Manifest.Costs.FundingPolicy) {
			book.SetFundingApr(c.Manifest.Costs.FundingApr)
		}
		book.EnableAttribution()
		switch {
		case c.PITDelistPenaltyBps == 0:
			book.SetPITDelistPenaltyBps(defaultPITDelistPenaltyBps)
		case c.PITDelistPenaltyBps > 0:
			book.SetPITDelistPenaltyBps(c.PITDelistPenaltyBps)
		}
		result.UniverseNominal = len(c.Snapshot.Universe.Investable)
		if rolling != nil {
			result.UniverseNominal = rolling.NominalSize()
		}
	}
	pairLegs := c.PITPairs
	if len(pairLegs) == 0 {
		pairLegs = registeredPairLegs(c)
	}
	bookState := func() backtest.State {
		if book != nil {
			return book.State()
		}
		return backtest.State{}
	}
	policy, err := newPolicyRun(c, combo.Columns...)
	if err != nil {
		return result, err
	}
	if policy == nil {
		if d := c.Manifest.Portfolio.EffectiveDriftThreshold(); d > 0 {
			if book != nil {
				book.SetDriftThreshold(d)
			}
			if account, ok := sink.(*AccountSink); ok {
				account.DriftThreshold = d
			}
		}
	}
	if policy != nil && book == nil {
		if _, ok := sink.(PolicySink); !ok {
			return result, errors.New("runner: lifecycle policy requires an allocation-capable sink and explicit position evidence")
		}
	}
	terminalSIDs := map[int32]bool{}
	originalPolicyContext := c.PolicyContext
	c.PolicyContext = func(ctx context.Context, p *factor.PortfolioContext) error {
		if originalPolicyContext != nil {
			if err := originalPolicyContext(ctx, p); err != nil {
				return err
			}
		}
		if p.ForceExit == nil {
			p.ForceExit = map[int32]string{}
		}
		for sid := range terminalSIDs {
			p.ForceExit[sid] = "terminal-settlement"
		}
		return nil
	}
	var policyPending *pendingProposal
	// pitAlive: Investable survivors of the last accepted decision (0 = none yet: the nominal pool is used), the
	// rolling denominator of the PITMinUniverseRatio gate; rejected decisions leave it unchanged.
	pitAlive := 0
	var history *research.ICHistory
	if research.IsHistoryMethod(combo.Method) {
		if combo.Label != "" {
			found := false
			for _, label := range c.Manifest.Labels {
				if label.Name == combo.Label {
					labelSpec = label
					found = true
					break
				}
			}
			if !found {
				return result, errors.New("runner: history label not declared")
			}
		}
		history, err = research.NewICHistory(256, labelSpec.Name, combo.Columns)
		if err != nil {
			return result, err
		}
	}
	var acc *research.Accumulator
	if len(c.Manifest.Labels) > 0 {
		names := make([]string, len(c.Manifest.Labels))
		for i, label := range c.Manifest.Labels {
			names[i] = label.Name
		}
		acc, err = research.NewAccumulator(append(plan.Outputs(), "score"), names)
		if err != nil {
			return result, err
		}
	}
	var barrier factor.RoundBarrier
	defer func() { barrier.Stop(); barrier.Join() }()
	var pending *factor.TargetPortfolio
	var executed *factor.TargetPortfolio
	var previousWeights map[int32]float64
	var previousColumns map[string]map[int32]factor.Numeric
	var evaluations []*evaluation
	quotes := map[int32]backtest.Quote{}
	var sequence uint64
	lastTime := int64(0)
	lastSourceGrid := int64(0)
	finish := func(now int64) error {
		for i := 0; i < len(evaluations); {
			e := evaluations[i]
			if e.deadline > now {
				i++
				continue
			}
			evalUniv := e.universe
			if evalUniv.Version == "" {
				evalUniv = c.Snapshot.Universe
			}
			labels := make([]research.Label, 0, len(evalUniv.Evaluation))
			for _, sid := range evalUniv.Evaluation {
				begin := e.begin[sid]
				end := e.end[sid]
				bAt := begin.AtMS
				if bAt <= e.frame.DecisionTime {
					bAt = e.frame.DecisionTime + c.LatencyMS
				}
				bn, en := factor.Numeric{Validity: factor.Missing}, factor.Numeric{Validity: factor.Missing}
				if begin.Price > 0 {
					bn = factor.Numeric{Value: begin.Price, Validity: factor.Valid}
				}
				if end.Price > 0 {
					en = factor.Numeric{Value: end.Price, Validity: factor.Valid}
				}
				l, err := research.ReturnLabel(e.label, sid, e.frame.DecisionTime, bAt, bAt+e.label.Horizon, max(bAt+e.label.Horizon, now), bn, en)
				if err != nil {
					return err
				}
				labels = append(labels, l)
			}
			report, err := research.Evaluate(e.frame, evalUniv, labels, research.EvaluationSpec{AsOf: now, PrimaryLabel: e.label.Name, CostRate: c.Manifest.Costs.FeeRate + c.Manifest.Costs.SlippageRate, CurrentWeights: e.weights, PreviousWeights: e.previous, PreviousColumns: e.previousColumns})
			if err != nil {
				return err
			}
			if err = acc.Add(report); err != nil {
				return err
			}
			if history != nil && e.label.Name == labelSpec.Name {
				for _, name := range combo.Columns {
					lm := report.Columns[name].Labels[labelSpec.Name]
					if lm.Pairs >= 2 {
						if err = history.Add(now, research.ICSample{Column: name, Label: labelSpec.Name, DecisionTime: e.frame.DecisionTime, MatureAt: now, AvailableAt: now, IC: lm.IC, RankIC: lm.RankIC, Samples: lm.Pairs}); err != nil {
							return err
						}
					}
				}
			}
			if out != nil {
				if err = out.Evaluation(report); err != nil {
					return err
				}
			}
			copy(evaluations[i:], evaluations[i+1:])
			evaluations[len(evaluations)-1] = nil
			evaluations = evaluations[:len(evaluations)-1]
		}
		return nil
	}
	for _, chunk := range c.Chunks {
		var input HistoricalInput
		if c.HistoricalInput != nil {
			input, err = c.HistoricalInput.Open(ctx, c, chunk)
		} else {
			input, err = openArchiveInput(ctx, c, chunk)
		}
		if err != nil {
			return result, err
		}
		defer func() { runErr = errors.Join(runErr, input.Close()) }()
		if err = seedArchiveRollingUniverse(c, chunk, rolling); err != nil {
			return result, err
		}
		if c.ObserveBatch == nil {
			// Run only reads batch records (digest, quotes, funding, rolling universe),
			// so the input may retain the very same Values maps.
			if sharer, ok := input.(interface{ ShareBatchRecords() }); ok {
				sharer.ShareBatchRecords()
			}
		}
		driver := newReplayInput(input, c, chunk)
		for {
			batch, nextErr := driver.Next(ctx)
			if errors.Is(nextErr, io.EOF) {
				break
			}
			if nextErr != nil {
				return result, nextErr
			}
			now := batch.AtMS
			sourceGrid := int64(0)
			if c.SourceEventDecisions {
				sourceGrid, err = sourceDecisionGrid(c, batch)
				if err != nil {
					return result, err
				}
				if sourceGrid != 0 && sourceGrid <= lastSourceGrid {
					return result, errors.New("runner: source decision grid was already evaluated or moved backwards")
				}
			}
			if c.HistoricalInput != nil {
				if hashErr := inputDigest.Add(batch.Records); hashErr != nil {
					return result, hashErr
				}
			}
			warming := now-c.DecisionDelayMS < chunk.From
			decisionWarming := warming || c.SourceEventDecisions && sourceGrid != 0 && sourceGrid < chunk.From
			result.MaxRawRecords = max(result.MaxRawRecords, input.MaxRetainedRecords())
			if c.timeline != nil {
				if err = c.timeline.enter(ctx, c.timelineIndex, now); err != nil {
					return result, err
				}
			}
			if err = ctx.Err(); err != nil {
				return result, err
			}
			lastTime = now
			if rolling != nil && len(batch.Records) > 0 {
				rolling.Observe(batch.Records, now-c.DecisionDelayMS, now, c.Snapshot.ReplayTime)
			}
			// Price availability and explicit funding settlements precede decisions at
			// equal timestamps. Such prices cannot execute that new decision.
			for _, r := range batch.Records {
				if r.Series.Source == c.Prices.Source && r.Series.TimeFrame == c.Prices.TimeFrame {
					if r.EventTime > now || r.AvailableAt > now || r.IngestedAt > now {
						return result, errors.New("runner: execution quote unavailable before publication or receipt")
					}
					n := factor.Number(r.Series.Values, c.Prices.Field)
					if n.Validity != factor.Valid || n.Value <= 0 {
						continue
					}
					q := backtest.Quote{AtMS: r.EventTime, AvailableAt: max(r.AvailableAt, r.IngestedAt), Price: n.Value}
					q = withSpread(q, r.Series.Values)
					if old, ok := quotes[r.Series.Sid]; ok && old.AtMS > q.AtMS {
						continue
					}
					quotes[r.Series.Sid] = q
					if book != nil && !warming {
						if err = book.Mark(r.Series.Sid, q, now); err != nil {
							return result, err
						}
					}
					if observer, ok := sink.(QuoteObserver); ok && !warming {
						if err = observer.ObserveQuote(ctx, r.Series.Sid, q, now); err != nil {
							return result, err
						}
					}
					for _, e := range evaluations {
						if q.AtMS >= e.frame.DecisionTime+c.LatencyMS && q.AtMS <= e.frame.DecisionTime+c.ExpiryMS {
							if _, ok := e.begin[r.Series.Sid]; !ok {
								e.begin[r.Series.Sid] = q
								e.deadline = max(e.deadline, q.AtMS+e.label.Horizon+c.LabelWaitMS)
							}
						}
						begin, ok := e.begin[r.Series.Sid]
						if ok && q.AtMS == begin.AtMS+e.label.Horizon {
							e.end[r.Series.Sid] = q
						}
					}
				}
			}
			for _, r := range batch.Records {
				if r.Series.Source == c.FundingSource && isStreamFundingPolicy(c.Manifest.Costs.FundingPolicy) {
					if c.isSpotSID(r.Series.Sid) {
						continue
					}
					if r.AvailableAt > now || r.IngestedAt > now || r.EventTime != now {
						return result, errors.New("runner: funding settlement unavailable or delivered late")
					}
					n := factor.Number(r.Series.Values, "rate")
					if n.Validity != factor.Valid {
						return result, errors.New("runner: invalid funding rate")
					}
					f := backtest.Funding{ID: fmt.Sprintf("%s:%d:%d", r.Series.Source, r.Series.Sid, r.EventTime), SID: r.Series.Sid, AtMS: r.EventTime, AvailableAt: max(r.AvailableAt, r.IngestedAt), Rate: n.Value}
					if observer, ok := sink.(FundingObserver); ok && !warming {
						skipFlatUnmarked := false
						if c.HistoricalInput != nil || c.Manifest.Costs.FundingPolicy == "storage" {
							if accSink, isAcc := sink.(*AccountSink); isAcc {
								ready, readyErr := accSink.HasMarkOrActiveExposure(ctx, r.Series.Sid)
								if readyErr != nil {
									return result, readyErr
								}
								skipFlatUnmarked = !ready
							}
						}
						if !skipFlatUnmarked {
							if err = observer.ObserveFunding(ctx, f, now); err != nil {
								return result, err
							}
						}
					}
					if book != nil && !warming {
						if (c.HistoricalInput != nil || c.Manifest.Costs.FundingPolicy == "storage") && !book.HasMark(r.Series.Sid) && book.State().Quantities[r.Series.Sid] == 0 {
							continue
						}
						if err = book.ApplyFunding(f, now); err != nil {
							return result, err
						}
					}
				}
			}
			if c.TerminalSettlementSource != "" && !warming {
				for _, r := range batch.Records {
					if r.Series.Source != c.TerminalSettlementSource {
						continue
					}
					e, parseErr := terminalRecord(r, now)
					if parseErr != nil {
						return result, parseErr
					}
					if book != nil {
						if _, err = book.ApplyTerminalSettlement(e, now); err != nil {
							return result, err
						}
					} else {
						observer, ok := sink.(interface {
							ObserveTerminalSettlementRecord(context.Context, factor.VersionRecord, int64) error
						})
						if !ok {
							return result, errors.New("runner: terminal settlement requires paper account sink")
						}
						if err = observer.ObserveTerminalSettlementRecord(ctx, r, now); err != nil {
							return result, err
						}
					}
					terminalSIDs[e.SID] = true
					delete(quotes, e.SID)
				}
			}
			if c.OptionExpirySource != "" && !warming {
				observer, ok := sink.(interface {
					ObserveOptionExpiryRecord(context.Context, factor.VersionRecord, int64) error
				})
				if !ok {
					return result, errors.New("runner: option expiry requires account-backed Events sink")
				}
				for _, r := range batch.Records {
					if r.Series.Source == c.OptionExpirySource {
						if err = observer.ObserveOptionExpiryRecord(ctx, r, now); err != nil {
							return result, err
						}
					}
				}
			}
			if c.ObserveBatch != nil {
				if err = c.ObserveBatch(ctx, batch); err != nil {
					return result, err
				}
			}
			if book != nil && !warming && !book.Liquidated() {
				if nav := book.State().NAV; nav <= 0 {
					result.Liquidated, result.LiquidatedAtMS, result.LiquidatedCause = true, now, core.LiquidationEquityDepleted
					result.LiquidatedNAV = book.Liquidate()
					result.WindowEndMS = windowEndMS(c.Chunks)
					result.LiquidatedReason = fmt.Sprintf("strategy NAV %.6f <= 0 at %d, positions closed at the last marks, exit", result.LiquidatedNAV, now)
					pending, policyPending = nil, nil
					if navOut, ok := out.(NavOutput); ok {
						if err = navOut.Nav(book.State(), now); err != nil {
							return result, err
						}
					}
					if c.timeline != nil {
						c.timeline.leave()
					}
					break
				}
			}
			if policyPending != nil {
				if now >= policyPending.spec.ExpireAt {
					policyPending = nil
					result.Skipped++
				} else {
					policyPending, err = policy.refresh(ctx, c, policyPending, sink, book, quotes, now)
					if err != nil {
						return result, err
					}
					ready, readyErr := proposalReady(ctx, sink, policyPending, policy.previous, quotes, now, c.Snapshot.Universe.Tracked, book)
					if readyErr != nil {
						return result, readyErr
					}
					if ready {
						var receipt execution.PolicyReceipt
						if book != nil {
							receipt, err = book.AcceptProposal(policyPending.proposal, policyPending.version, policyPending.cursor, quotes, now, c.Manifest.Costs.FeeRate, c.Manifest.Costs.SlippageRate)
						} else {
							receipt, err = sink.(PolicySink).AcceptProposal(ctx, policyPending.proposal, policyPending.version, policyPending.cursor, copyQuotes(quotes), now)
						}
						if receipt.Accepted {
							if acceptErr := policy.accepted(policyPending); acceptErr != nil {
								return result, acceptErr
							}
							if policyPending.proposal.Target != nil {
								result.Executions++
								result.TargetsAccepted++
								state := bookState()
								if source, ok := sink.(StateSource); ok {
									state, err = source.StrategyState(ctx, now)
									if err != nil {
										return result, err
									}
								}
								if outputErr := emitAllocationAccepted(out, policyPending.proposal.Target, state, now); outputErr != nil {
									return result, outputErr
								}
							}
							policyPending = nil
						}
						if errors.Is(err, execution.ErrPolicyEvidenceChanged) {
							err = nil
						}
						if err != nil {
							return result, err
						}
						if receipt.SendError != nil {
							return result, receipt.SendError
						}
					}
				}
			}
			if pending != nil {
				sp := pending.Spec()
				if now >= sp.ExpireAt {
					pending = nil
					result.Skipped++
				} else if now >= sp.ExecutableAt {
					ready := true
					effective, err := pending.EffectiveTargets(executed)
					if err != nil {
						return result, err
					}
					targetsToExecute := effective
					if sp.Mode == factor.Patch {
						targetsToExecute = pending.Targets()
					}
					for sid := range targetsToExecute {
						settled, err := terminalQuoteExempt(ctx, sink, book, sid, targetsToExecute[sid] == 0)
						if !settled && err == nil {
							settled, err = optionQuoteExempt(ctx, sink, sid, targetsToExecute[sid] == 0, now)
						}
						if err != nil {
							return result, err
						}
						if settled {
							continue
						}
						q, ok := quotes[sid]
						if !ok || q.AtMS < sp.ExecutableAt || q.AvailableAt > now {
							ready = false
						}
					}
					if ready {
						if sink != nil {
							if err = sink.ProcessSnapshot(ctx, pending, copyQuotes(quotes), now); err != nil {
								return result, err
							}
						}
						if c.Mode == Weights {
							if err = book.Execute(pending, quotes, now, c.Manifest.Costs.FeeRate, c.Manifest.Costs.SlippageRate); err != nil {
								return result, err
							}
						}
						result.Executions++
						result.TargetsAccepted++
						executed, err = factor.NewTargetPortfolio(sp, effective)
						if err != nil {
							return result, err
						}
						if out != nil {
							state := bookState()
							if source, ok := sink.(StateSource); ok {
								state, err = source.StrategyState(ctx, now)
								if err != nil {
									return result, err
								}
							}
							if err = emitTargetAccepted(out, pending, state, now); err != nil {
								return result, err
							}
						}
						pending = nil
					}
				}
			}
			if err = finish(now); err != nil {
				return result, err
			}
			grid := now - c.DecisionDelayMS
			gridOffset := chunk.From
			if policy != nil {
				gridOffset = 0
			}
			if origin := barGridOrigin(c.DecisionInterval); origin != 0 {
				// multi-day bars (3d, 1w ...) close on the engine's own origin (1970-01-02 / 01-05), not on epoch multiples
				gridOffset = origin
			}
			decisionBatch := grid > 0 && (grid-gridOffset)%c.DecisionInterval == 0
			if c.SourceEventDecisions {
				grid = sourceGrid
				decisionBatch = grid > 0
			}
			if !decisionBatch {
				if c.timeline != nil {
					c.timeline.leave()
				}
				continue
			}
			spec := c.Snapshot
			spec.GridTime = grid
			spec.DecisionTime = now
			if spec.ReplayTime != 0 {
				spec.ReplayTime = now
			}
			visible, err := input.Visible(ctx, grid, now, spec.ReplayTime)
			if err != nil {
				return result, err
			}
			var rollingDiag *factor.Diagnostic
			if rolling != nil {
				rolling.Observe(visible, grid, now, spec.ReplayTime)
				alive := rollingAliveSIDs(plan, rolling.Candidates(), visible, grid, now, spec.ReplayTime)
				rolledUniv, reconstituted := rolling.Select(grid, alive, decisionWarming)
				spec.Universe = rolledUniv
				spec.TrackedQuotesOnly = false
				if !decisionWarming {
					if deadHeld := rollingDeadHeldSIDs(book, pending, executed, policy, rolledUniv.Investable, alive); len(deadHeld) > 0 {
						exited := book.ExitAtLastMark(deadHeld, c.Manifest.Costs.FeeRate, c.Manifest.Costs.SlippageRate)
						if pending, err = backtest.DropTargets(pending, deadHeld); err != nil {
							return result, err
						}
						if executed, err = backtest.DropTargets(executed, deadHeld); err != nil {
							return result, err
						}
						result.DelistExits += len(exited)
						if policy != nil {
							if forgetter, ok := policy.policy.(factor.AssetForgetter); ok {
								if _, external := sink.(PolicySink); !external {
									if policyPending != nil {
										result.Skipped++
										policyPending = nil
									}
									if err = book.ForgetPolicyAssets(deadHeld, forgetter.ForgetAssets); err != nil {
										return result, err
									}
								}
							}
						}
					}
					if reconstituted {
						pitAlive = len(rolledUniv.Investable)
						rollingDiag = &factor.Diagnostic{Code: "rolling-universe-reconstitute", Detail: "reconstituted point-in-time liquid universe"}
					}
					if len(rolledUniv.Investable) < 2 {
						if len(rolledUniv.Tracked) > 0 {
							warmSpec := spec
							warmSpec.Universe = factor.Universe{
								Version:    rolledUniv.Version + "#warm",
								Investable: rolledUniv.Tracked,
								Reference:  rolledUniv.Tracked,
								Tradable:   rolledUniv.Tracked,
								Evaluation: rolledUniv.Tracked,
								Tracked:    rolledUniv.Tracked,
								Static:     false,
							}
							warmReq, reqErr := requirements(plan, warmSpec, grid)
							if reqErr != nil {
								return result, reqErr
							}
							warmToken, wErr := barrier.Begin(plan.Hash(), warmSpec, warmReq, now+c.ExpiryMS)
							if wErr == nil {
								warmReqSet := make(map[factor.StreamKey]bool, len(warmReq))
								for _, r := range warmReq {
									warmReqSet[factor.StreamKey{SID: r.SID, Source: r.Source, TimeFrame: r.TimeFrame}] = true
								}
								for _, r := range visible {
									if warmReqSet[factor.StreamKey{SID: r.Series.Sid, Source: r.Series.Source, TimeFrame: r.Series.TimeFrame}] {
										_ = barrier.Observe(warmToken, r, now)
									}
								}
								if warmSnap, fErr := barrier.Freeze(warmToken, now); fErr == nil {
									_, _ = engine.evaluate(ctx, warmSnap)
								}
							}
						}
						result.PausedPeriods++
						if c.timeline != nil {
							c.timeline.leave()
						}
						continue
					}
				} else if len(rolledUniv.Investable) == 0 {
					if c.timeline != nil {
						c.timeline.leave()
					}
					continue
				}
			}
			req, reqErr := requirements(plan, spec, grid)
			if reqErr != nil {
				return result, reqErr
			}
			requested := map[factor.StreamKey]bool{}
			for _, r := range req {
				requested[factor.StreamKey{SID: r.SID, Source: r.Source, TimeFrame: r.TimeFrame}] = true
			}
			token, err := barrier.Begin(plan.Hash(), spec, req, now+c.ExpiryMS)
			if err != nil {
				return result, err
			}
			for _, r := range visible {
				if !requested[factor.StreamKey{SID: r.Series.Sid, Source: r.Series.Source, TimeFrame: r.Series.TimeFrame}] {
					continue
				}
				if err = barrier.Observe(token, r, now); err != nil {
					return result, err
				}
			}
			snapshot, err := barrier.Freeze(token, now)
			if err == nil {
				pitAlive = len(spec.Universe.Investable) // complete snapshot: the whole pool is alive
			}
			var pitDiag *factor.Diagnostic
			pausedSkip := false
			if errors.Is(err, factor.ErrSnapshotIncomplete) && book != nil && c.PITMinUniverseRatio >= 0 {
				var incomplete *factor.SnapshotIncompleteError
				if errors.As(err, &incomplete) {
					var reduced factor.Universe
					var dropped []int32
					var ok, allPaused bool
					if len(pairLegs) > 0 {
						reduced, dropped, allPaused, ok = pitReducePairs(spec.Universe, incomplete.Status, pairLegs)
					} else {
						reduced, dropped, ok = pitReduceUniverse(spec.Universe, incomplete.Status, c.PITMinUniverseRatio, pitAlive)
					}
					// 081/083: under the lifecycle policy only instruments never seen (not yet listed, never held) are
					// dropped without further ado. Seen ones (delisted / gapped) are dropped too when the policy can
					// scrub its checkpoint (AssetForgetter) and the Book is the evidence source: the Book closes them
					// at the last mark and the checkpoint / previous allocation forget them (forgetDropped).
					scrubPolicy := false
					if ok && policy != nil && !book.NeverSeenAll(dropped) {
						_, forgets := policy.policy.(factor.AssetForgetter)
						_, external := sink.(PolicySink)
						if !forgets || external {
							ok = false
						} else {
							scrubPolicy = true
						}
					}
					forgetDropped := func() error {
						if !scrubPolicy || decisionWarming {
							return nil
						}
						if policyPending != nil {
							// computed against a universe that still held the dropped instruments
							result.Skipped++
							policyPending = nil
						}
						return book.ForgetPolicyAssets(dropped, policy.policy.(factor.AssetForgetter).ForgetAssets)
					}
					tiny := ok && len(pairLegs) == 0 && len(reduced.Investable) < 2
					if ok && (len(reduced.Investable) == 0 || tiny) {
						// 070: every leg of every pair is gone (or, weights mode, fewer than 2 instruments survive a
						// gate-passing reduction): close what is held, pause, skip the period without counting it as
						// incomplete
						pitAlive = len(reduced.Investable)
						if !decisionWarming {
							if tiny {
								result.UniverseDrops += len(dropped)
								result.UniverseDropDecisions++
								if result.DroppedBySID == nil {
									result.DroppedBySID = map[int32]int{}
								}
								for _, sid := range dropped {
									result.DroppedBySID[sid]++
								}
							}
							exited := book.ExitAtLastMark(dropped, c.Manifest.Costs.FeeRate, c.Manifest.Costs.SlippageRate)
							if pending, err = backtest.DropTargets(pending, dropped); err != nil {
								return result, err
							}
							if executed, err = backtest.DropTargets(executed, dropped); err != nil {
								return result, err
							}
							result.DelistExits += len(exited)
							result.PausedPeriods++
							if err = forgetDropped(); err != nil {
								return result, err
							}
						}
						pausedSkip, ok = true, false
					}
					if ok {
						if !decisionWarming && allPaused {
							result.PausedPeriods++
						}
						pitSpec := spec
						pitSpec.Universe = reduced
						pitReqs, pitReqErr := requirements(plan, pitSpec, grid)
						if pitReqErr != nil {
							return result, pitReqErr
						}
						pitToken, beginErr := barrier.Begin(plan.Hash(), pitSpec, pitReqs, now+c.ExpiryMS)
						if beginErr != nil {
							return result, beginErr
						}
						pitRequested := map[factor.StreamKey]bool{}
						for _, r := range pitReqs {
							pitRequested[factor.StreamKey{SID: r.SID, Source: r.Source, TimeFrame: r.TimeFrame}] = true
						}
						for _, r := range visible {
							if !pitRequested[factor.StreamKey{SID: r.Series.Sid, Source: r.Series.Source, TimeFrame: r.Series.TimeFrame}] {
								continue
							}
							if observeErr := barrier.Observe(pitToken, r, now); observeErr != nil {
								return result, observeErr
							}
						}
						pitSnap, pitErr := barrier.Freeze(pitToken, now)
						if pitErr == nil {
							snapshot, err, spec = pitSnap, nil, pitSpec
							pitAlive = len(reduced.Investable) // accepted: the next gate compares against this survivor count
							var exited []int32
							if !decisionWarming {
								exited = book.ExitAtLastMark(dropped, c.Manifest.Costs.FeeRate, c.Manifest.Costs.SlippageRate)
								if pending, err = backtest.DropTargets(pending, dropped); err != nil {
									return result, err
								}
								if executed, err = backtest.DropTargets(executed, dropped); err != nil {
									return result, err
								}
								result.UniverseDrops += len(dropped)
								result.UniverseDropDecisions++
								result.DelistExits += len(exited)
								if err = forgetDropped(); err != nil {
									return result, err
								}
								if result.DroppedBySID == nil {
									result.DroppedBySID = map[int32]int{}
								}
								for _, sid := range dropped {
									result.DroppedBySID[sid]++
								}
								if len(result.UniverseDropLog) < maxUniverseDropLog {
									result.UniverseDropLog = append(result.UniverseDropLog, UniverseDropItem{GridTime: grid, Dropped: dropped, Exited: exited})
								}
							}
							pitDiag = &factor.Diagnostic{Code: "pit-universe-drop", Detail: fmt.Sprintf("dropped %d instruments without input at this grid: %v", len(dropped), dropped)}
						} else {
							err = pitErr
						}
					}
				}
			}
			if pausedSkip {
				if c.timeline != nil {
					c.timeline.leave()
				}
				continue
			}
			if errors.Is(err, factor.ErrSnapshotIncomplete) {
				if !decisionWarming {
					result.Incomplete++
					var incomplete *factor.SnapshotIncompleteError
					if errors.As(err, &incomplete) {
						recordIncompleteStreams(&result, incompleteIndexes, incomplete.Status, grid)
					}
					if policy != nil {
						evidence, evidenceErr := policyEvidence(ctx, sink, book, now)
						if evidenceErr != nil {
							return result, evidenceErr
						}
						sequence = max(sequence+1, evidence.PlanSequence+1)
						nav := c.InitialNAV
						if book != nil {
							nav = bookState().NAV
						}
						if source, ok := sink.(BudgetSource); ok {
							nav, evidenceErr = source.StrategyNAV(ctx, now)
							if evidenceErr != nil {
								return result, evidenceErr
							}
						}
						monitor, monitorErr := policyMonitoringFrame(plan.Hash(), grid, now, evidence)
						if monitorErr != nil {
							return result, monitorErr
						}
						sp := engine.portfolioSpec(monitor, spec.Universe, sequence, nav, now+c.LatencyMS, now+c.ExpiryMS)
						candidate, candidateErr := policy.propose(ctx, c, monitor, spec.Universe, nil, sp, grid, evidence, quotes, true)
						if candidateErr != nil {
							return result, candidateErr
						}
						if err := emitAllocationDecision(out, monitor, candidate.proposal.Target, append(candidate.proposal.Reasons, factor.Diagnostic{Code: "policy-monitor-incomplete", Detail: "only expiry and hard exits checked; no ordinary ranking step"})); err != nil {
							return result, err
						}
						if !candidate.noop {
							policyPending = candidate
						}
					}
				}
				if c.timeline != nil {
					c.timeline.leave()
				}
				continue
			}
			if err != nil {
				return result, err
			}
			frame, err := engine.evaluate(ctx, snapshot)
			if err != nil {
				return result, err
			}
			if policy != nil {
				policy.observeSnapshot(c, plan, snapshot, visible, quotes, grid, now)
			}
			if c.SourceEventDecisions {
				lastSourceGrid = grid
			}
			result.MaxRetainedValues = max(result.MaxRetainedValues, engine.session.RetainedValues())
			if decisionWarming {
				if c.timeline != nil {
					c.timeline.leave()
				}
				continue
			}
			if book != nil {
				book.SampleExposure()
			}
			if navOut, ok := out.(NavOutput); ok && book != nil {
				if err = navOut.Nav(book.State(), now); err != nil {
					return result, err
				}
			}
			frame, diags, err := engine.combine(frame, spec.Universe, history)
			if err != nil {
				return result, err
			}
			sequence++
			nav := c.InitialNAV
			if book != nil {
				nav = bookState().NAV
			}
			if source, ok := sink.(BudgetSource); ok && (c.Mode == Trade || c.Mode == Events) {
				nav, err = source.StrategyNAV(ctx, now)
				if err != nil {
					return result, err
				}
			}
			var evidence factor.PortfolioEvidence
			if policy != nil {
				evidence, err = policyEvidence(ctx, sink, book, now)
				if err != nil {
					return result, err
				}
				sequence = max(sequence, evidence.PlanSequence+1)
			}
			p, pdiag, err := engine.buildPortfolio(frame, spec.Universe, sequence, nav, now+c.LatencyMS, now+c.ExpiryMS)
			if err != nil {
				return result, err
			}
			diags = append(diags, pdiag...)
			if rolling != nil && policy == nil {
				var rdiag []factor.Diagnostic
				pSpec := engine.portfolioSpec(frame, spec.Universe, sequence, nav, now+c.LatencyMS, now+c.ExpiryMS)
				p, rdiag, err = ensureRollingGracefulExit(p, executed, book, spec.Universe, pSpec)
				if err != nil {
					return result, err
				}
				diags = append(diags, rdiag...)
			}
			if rollingDiag != nil {
				diags = append(diags, *rollingDiag)
			}
			if pitDiag != nil {
				diags = append(diags, *pitDiag)
			}
			result.Decisions++
			if book != nil {
				result.UniverseDecisions++
			}
			var policyWeights map[int32]float64
			if policy != nil {
				portfolioSpec := engine.portfolioSpec(frame, spec.Universe, sequence, nav, now+c.LatencyMS, now+c.ExpiryMS)
				proposal, proposalErr := policy.propose(ctx, c, frame, spec.Universe, p, portfolioSpec, grid, evidence, quotes, false)
				if proposalErr != nil {
					return result, proposalErr
				}
				diags = append(diags, proposal.proposal.Reasons...)
				if outputErr := emitAllocationDecision(out, frame, proposal.proposal.Target, diags); outputErr != nil {
					return result, outputErr
				}
				if proposal.proposal.Target == nil {
					policyWeights = previousWeights
				} else {
					effective, effectiveErr := proposal.proposal.Target.EffectiveAllocations(policy.previous)
					if effectiveErr != nil {
						return result, effectiveErr
					}
					valued, valueErr := factor.NewPortfolioTarget(proposal.proposal.Target.Spec(), effective)
					if valueErr != nil {
						return result, valueErr
					}
					policyWeights = allocationWeights(valued, quotes)
				}
				if policyPending != nil {
					result.Skipped++
				}
				policyPending = proposal
				if proposal.noop {
					policyPending = nil
					result.Skipped++
				}
			} else if out != nil {
				if err = out.Decision(factor.CloneFrame(frame), p, diags); err != nil {
					return result, err
				}
			}
			if policy == nil && p != nil {
				if pending != nil {
					result.Skipped++
				}
				pending = p
			} else if policy == nil {
				result.Skipped++
			}
			if acc != nil {
				if len(evaluations)+len(c.Manifest.Labels) > c.MaxPending {
					return result, errors.New("runner: pending label bound exceeded")
				}
				var weights map[int32]float64
				if p != nil {
					weights = p.Targets()
				}
				if policy != nil {
					weights = policyWeights
				}
				evalUniv := c.Snapshot.Universe
				if rolling != nil {
					evalUniv = spec.Universe
				}
				for _, label := range c.Manifest.Labels {
					e := &evaluation{label: label, frame: frame, universe: evalUniv, begin: map[int32]backtest.Quote{}, end: map[int32]backtest.Quote{}, previous: previousWeights, weights: weights, deadline: now + c.ExpiryMS + label.Horizon + c.LabelWaitMS, previousColumns: previousColumns}
					evaluations = append(evaluations, e)
				}
				if weights != nil {
					previousWeights = weights
				}
				previousColumns = factor.CloneFrame(frame).Values
				result.MaxPendingEvaluations = max(result.MaxPendingEvaluations, len(evaluations))
			}
			if c.timeline != nil {
				c.timeline.leave()
			}
		}
		if book != nil {
			book.EndChunk()
		}
		if err = input.Close(); err != nil {
			return result, err
		}
		if result.Liquidated {
			break // bankrupt: the remaining chunks are never read
		}
	}
	if book != nil && !book.Liquidated() {
		// the last marks already left the account at <= 0 (no decision followed): same bankruptcy, at the last event
		if nav := book.State().NAV; nav <= 0 {
			result.Liquidated, result.LiquidatedAtMS, result.LiquidatedCause = true, lastTime, core.LiquidationEquityDepleted
			result.LiquidatedNAV = book.Liquidate()
			result.WindowEndMS = windowEndMS(c.Chunks)
			result.LiquidatedReason = fmt.Sprintf("strategy NAV %.6f <= 0 at %d (end of the run), positions closed at the last marks, exit", result.LiquidatedNAV, lastTime)
		}
	}
	result.Unresolved = len(evaluations)
	if len(evaluations) > 0 {
		result.UnresolvedByHorizon = map[string]int{}
		for _, e := range evaluations {
			result.UnresolvedByHorizon[e.label.Name]++
		}
	}
	if pending != nil {
		result.Skipped++
	}
	if policyPending != nil {
		result.Skipped++
	}
	result.Book = bookState()
	if book != nil {
		result.PITGapLoss, result.PITDelistLoss = book.PITExitLosses()
		result.Attribution = buildAttribution(book.Attribution(), c.Snapshot.SIDMap)
	}
	if source, ok := sink.(StateSource); ok {
		result.Book, err = source.StrategyState(ctx, lastTime)
		if err != nil {
			return result, err
		}
	}
	if account, ok := sink.(*AccountSink); ok {
		snapshot, snapshotErr := account.Account.Snapshot(ctx)
		if snapshotErr != nil {
			return result, snapshotErr
		}
		result.Account = &snapshot
	}
	if acc != nil {
		result.Summary = acc.Summary()
	}
	if c.observe != nil && c.observe.pairs != nil {
		result.Pairs = c.observe.pairs(c.InitialNAV)
		allSkipped := len(result.Pairs) > 0
		for _, p := range result.Pairs {
			result.PairsGrossPnL += p.PnL
			allSkipped = allSkipped && p.Unavailable != ""
		}
		result.AllPairsUnavailable = allSkipped
		if c.InitialNAV > 0 && (result.Book.NAV > 0 || result.Liquidated) {
			result.PairsNAVReturn = fin(result.Book.NAV/c.InitialNAV - 1)
			result.PairsResidual = fin(result.PairsNAVReturn - result.PairsGrossPnL)
		}
	}
	result.NodeCount = plan.NodeCount()
	result.NodeUpdates = engine.session.Updates()
	return result, nil
}
func windowEndMS(chunks []Chunk) int64 {
	if len(chunks) == 0 {
		return 0
	}
	return chunks[len(chunks)-1].To
}
func withSpread(q backtest.Quote, values map[string]any) backtest.Quote {
	bid, ask := factor.Number(values, "bid"), factor.Number(values, "ask")
	if bid.Validity == factor.Valid && ask.Validity == factor.Valid {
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
		Execution                                                   ExecutionConfig
	}{c.Prices, c.FundingSource, c.OptionExpirySource, c.TerminalSettlementSource, c.SourceEventDecisions, c.Factor.Source, c.Factor.TimeFrame, c.InitialNAV, c.ExpiryMS, c.LabelWaitMS, c.Snapshot.ReplayTime != 0, ranges, e})
	if err != nil {
		return "", err
	}
	hash := sha256.Sum256(body)
	return hex.EncodeToString(hash[:]), nil
}
func requirements(plan *factor.Plan, spec factor.SnapshotSpec, at int64) ([]factor.Requirement, error) {
	u := spec.Universe
	baseIDs := append(append([]int32{}, u.Reference...), u.Investable...)
	if !spec.TrackedQuotesOnly && len(u.Tracked) > 0 {
		baseIDs = append(baseIDs, u.Tracked...)
	}
	sort.Slice(baseIDs, func(i, j int) bool { return baseIDs[i] < baseIDs[j] })
	out := []factor.Requirement{}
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
			out = append(out, factor.Requirement{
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
