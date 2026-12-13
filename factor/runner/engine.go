package runner

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"sort"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/ledger"
	faccount "github.com/banbox/banbot/factor/account"
	"github.com/banbox/banbot/factor/backtest"
	fcore "github.com/banbox/banbot/factor/core"
	finput "github.com/banbox/banbot/factor/input"
	finputs "github.com/banbox/banbot/factor/inputs"
	fportfolio "github.com/banbox/banbot/factor/portfolio"
	"github.com/banbox/banbot/factor/research"
	fstore "github.com/banbox/banbot/factor/store"
)

// Run replays the configured archive through the factor engine. It is a thin
// driver over replayRun, whose stages are: init -> per round (feed -> settle ->
// decide) -> finalize. Errors of closers and of the run artifact are joined
// into the returned error in the same order the original deferred calls ran.
func Run(ctx context.Context, c Config, sink Sink, out Output) (result Result, runErr error) {
	rt := newReplayRun(c, sink, out)
	defer func() { result = rt.result }()
	defer func() { runErr = rt.finalize(runErr) }()
	defer func() { rt.runClosers(&runErr) }()
	runErr = rt.run(ctx)
	return rt.result, runErr
}

// replayRun owns all mutable state of one Run. One replayRun is used by exactly
// one goroutine.
type replayRun struct {
	c      Config
	sink   Sink
	out    Output
	result Result

	inputDigest       *finput.InputDigester
	incompleteIndexes map[fcore.StreamKey]int
	plan              *fcore.Plan
	combo             research.ComboSpec
	engine            *decisionEngine
	rolling           *finputs.RollingUniverseSelector
	book              *backtest.Book
	pairLegs          [][2]int32
	policy            *policyRun
	history           *research.ICHistory
	labelSpec         research.LabelSpec
	acc               *research.Accumulator
	barrier           fcore.RoundBarrier

	terminalSIDs    map[int32]bool
	policyPending   *pendingProposal
	pitAlive        int // Investable survivors of the last accepted decision (0 = none yet: the nominal pool is used)
	pending         *fportfolio.TargetPortfolio
	executed        *fportfolio.TargetPortfolio
	previousWeights map[int32]float64
	previousColumns map[string]map[int32]fcore.Numeric
	evaluations     []*evaluation
	quotes          map[int32]backtest.Quote
	sequence        uint64
	lastTime        int64
	lastSourceGrid  int64

	closers []func(*error) // run in reverse registration order, like deferred calls
}

// round is the per-batch scratch shared by the stages of one replay round.
type round struct {
	input           finput.HistoricalInput
	chunk           finput.Chunk
	batch           finput.HistoricalBatch
	now, sourceGrid int64
	grid            int64
	warming         bool
	decisionWarming bool
	skip            bool // the round ends without a decision
	spec            fcore.SnapshotSpec
	snapshot        *fcore.Snapshot
	visible         []fstore.VersionRecord
	rollingDiag     *fportfolio.Diagnostic
	pitDiag         *fportfolio.Diagnostic
}

func newReplayRun(c Config, sink Sink, out Output) *replayRun {
	rt := &replayRun{c: c, sink: sink, out: out}
	rt.result.Engine, rt.result.StrategyID, rt.result.AccountID = "factor", c.StrategyID, c.AccountID
	rt.c.Snapshot = fcore.CloneSnapshotSpec(rt.c.Snapshot)
	rt.c.Snapshot.TrackedQuotesOnly = true
	rt.inputDigest = finput.NewInputDigester(c.HistoricalInput != nil && c.ObserveBatch == nil)
	rt.incompleteIndexes = make(map[fcore.StreamKey]int)
	rt.terminalSIDs = map[int32]bool{}
	rt.quotes = map[int32]backtest.Quote{}
	return rt
}

func (rt *replayRun) bookState() backtest.State {
	if rt.book != nil {
		return rt.book.State()
	}
	return backtest.State{}
}

func (rt *replayRun) onClose(fn func(*error)) { rt.closers = append(rt.closers, fn) }

func (rt *replayRun) runClosers(runErr *error) {
	for i := len(rt.closers) - 1; i >= 0; i-- {
		rt.closers[i](runErr)
	}
	rt.closers = nil
}

// run drives the stages: init, one replayChunk per archive chunk, finalizeResult.
func (rt *replayRun) run(ctx context.Context) error {
	if err := rt.init(ctx); err != nil {
		return err
	}
	for _, chunk := range rt.c.Chunks {
		if err := rt.replayChunk(ctx, chunk); err != nil {
			return err
		}
		if rt.result.Liquidated {
			break // bankrupt: the remaining chunks are never read
		}
	}
	return rt.finalizeResult(ctx)
}

// finalize runs after every closer: it sorts incomplete streams, completes the
// manifest with the input digest and writes the run artifact.
func (rt *replayRun) finalize(runErr error) error {
	sort.Slice(rt.result.IncompleteStreams, func(i, j int) bool {
		a, b := rt.result.IncompleteStreams[i].StreamKey, rt.result.IncompleteStreams[j].StreamKey
		if a.SID != b.SID {
			return a.SID < b.SID
		}
		if a.Source != b.Source {
			return a.Source < b.Source
		}
		return a.TimeFrame < b.TimeFrame
	})
	digestBytes, digestErr := rt.inputDigest.Finish()
	if runErr == nil {
		runErr = digestErr
	}
	if rt.c.HistoricalInput != nil && rt.result.Manifest.Currency != "" {
		ref := research.SnapshotReference{ID: rt.c.HistoricalInput.Identity(), AdjustmentVersion: rt.c.Snapshot.AdjustmentVersion, Schemas: rt.c.Snapshot.Schemas, SourceVersions: rt.c.Snapshot.SourceVersions}
		if runErr == nil {
			ref.ContentDigest = hex.EncodeToString(digestBytes)
		}
		rt.result.Manifest.Snapshots = append(rt.result.Manifest.Snapshots, ref)
		rt.result.ManifestID = ""
		if runErr == nil {
			manifest, err := research.BuildManifest(rt.result.Manifest)
			if err != nil {
				runErr = errors.Join(runErr, err)
			} else {
				rt.result.Manifest, rt.result.ManifestID = manifest.Spec(), manifest.ID()
			}
		}
	}
	if paper, ok := rt.sink.(*faccount.AccountSink); ok && paper.Paper != nil {
		rt.result.AccountFills = paper.Paper.Metrics().Fills
		rt.result.Fills = paper.Paper.StrategyFillCount(ledger.StrategyID(rt.c.StrategyID))
	}
	artifact := makeRunArtifact(rt.result, runErr)
	if rt.c.ArtifactPath != "" {
		runErr = errors.Join(runErr, WriteRunArtifact(rt.c.ArtifactPath, artifact))
	}
	if writer, ok := rt.out.(RunArtifactOutput); ok {
		outputErr := writer.RunFinished(makeRunArtifact(rt.result, runErr))
		runErr = errors.Join(runErr, outputErr)
		if outputErr != nil && rt.c.ArtifactPath != "" {
			runErr = errors.Join(runErr, WriteRunArtifact(rt.c.ArtifactPath, makeRunArtifact(rt.result, runErr)))
		}
	}
	return runErr
}

// init runs the setup stages: prepareConfig -> buildEngine -> buildAccounting.
func (rt *replayRun) init(ctx context.Context) error {
	if err := rt.prepareConfig(ctx); err != nil {
		return err
	}
	if err := rt.buildEngine(ctx); err != nil {
		return err
	}
	return rt.buildAccounting()
}

// prepareConfig validates and prepares the Config and resolves the sink.
func (rt *replayRun) prepareConfig(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := ValidateReplayConfig(rt.c, rt.sink == nil); err != nil {
		return err
	}
	var prepareErr error
	// A Config prepared by the caller (PreparePortfolioConfig) already carries the observers its builder reports to.
	if rt.c.Observers == nil {
		rt.c.Observers = &RunObservers{}
	}
	rt.c, prepareErr = PreparePortfolioConfig(rt.c)
	if prepareErr == nil && rt.c.Observers != nil && rt.c.Observers.Reset != nil {
		rt.c.Observers.Reset() // result bookkeeping is per Run even when a prepared Config is run again
	}
	if prepareErr != nil {
		return prepareErr
	}
	if rt.c.HistoricalInput != nil {
		rt.c.Chunks = rt.c.HistoricalInput.Ranges()
	}
	if len(rt.c.Chunks) == 0 {
		return errors.New("runner: replay input is required")
	}
	if rt.c.Mode == Events && rt.sink == nil {
		paper, cleanup, err := NewPaperSink(ctx, rt.c)
		if err != nil {
			return err
		}
		rt.sink = paper
		rt.onClose(func(runErr *error) { *runErr = errors.Join(*runErr, cleanup()) })
	}
	if (rt.c.Mode == Trade || rt.c.Mode == Events) && rt.sink == nil {
		return errors.New("runner: events/trade require an account execution sink")
	}
	if rt.c.Mode == Trade || rt.c.Mode == Events {
		if _, ok := rt.sink.(BudgetSource); !ok {
			return errors.New("runner: account execution requires reconciled strategy NAV")
		}
		if _, ok := rt.sink.(StateSource); !ok {
			return errors.New("runner: account execution requires reconciled strategy state")
		}
	}
	if (rt.c.Mode == Trade || rt.c.Mode == Events) && isStreamFundingPolicy(rt.c.Manifest.Costs.FundingPolicy) {
		if _, ok := rt.sink.(FundingObserver); !ok {
			return errors.New("runner: account execution requires funding reconciliation")
		}
	}
	return nil
}

// buildEngine compiles the decision plan, completes the manifest lineage and
// creates the decision engine.
func (rt *replayRun) buildEngine(ctx context.Context) (err error) {
	if len(rt.c.Manifest.Labels) > 0 {
		rt.labelSpec = rt.c.Manifest.Labels[0]
	}
	rt.plan, rt.combo, err = compileDecision(rt.c)
	if err != nil {
		return err
	}
	rt.c.Manifest.ExecutionMode = string(rt.c.Mode)
	rt.c.Manifest.LatencyAssumption = fmt.Sprintf("visibility cutoff=grid+%dms; observable-event-after-decision+%dms; no OHLC reconstruction", rt.c.DecisionDelayMS, rt.c.LatencyMS)
	if rt.c.SourceEventDecisions {
		rt.c.Manifest.LatencyAssumption = fmt.Sprintf("closed source-event grid=%s/%s; decision at publication/receipt; observable-event-after-decision+%dms; no synthetic periodic decisions", rt.c.Factor.Source, rt.c.Factor.TimeFrame, rt.c.LatencyMS)
	}
	assumptions, err := runAssumptions(rt.c)
	if err != nil {
		return err
	}
	rt.c.Manifest.LatencyAssumption += "; replay-config=" + assumptions
	// Archive fingerprints belong to run lineage, outside strategy identity.
	for _, chunk := range rt.c.Chunks {
		if rt.c.HistoricalInput != nil {
			break
		}
		f, err := os.Open(chunk.Path)
		if err != nil {
			return err
		}
		h := sha256.New()
		_, err = io.Copy(h, f)
		closeErr := f.Close()
		if err != nil {
			return err
		}
		if closeErr != nil {
			return closeErr
		}
		digest := hex.EncodeToString(h.Sum(nil))
		rt.c.Manifest.Snapshots = append(rt.c.Manifest.Snapshots, research.SnapshotReference{ID: digest, ContentDigest: digest, AdjustmentVersion: rt.c.Snapshot.AdjustmentVersion, Schemas: rt.c.Snapshot.Schemas, SourceVersions: rt.c.Snapshot.SourceVersions})
	}
	if rt.c.Fin, err = resolveFinSource(ctx, rt.c, rt.plan, false); err != nil {
		return err
	}
	rt.engine, err = newDecisionEngine(rt.c, rt.plan, rt.combo)
	if err != nil {
		return err
	}
	rt.onClose(func(*error) { rt.engine.close() })
	rt.result.ManifestID = rt.engine.manifest.ID()
	rt.result.StrategyHash = rt.engine.manifest.StrategyHash()
	rt.result.Manifest = rt.engine.manifest.Spec()
	return nil
}

// buildAccounting creates the rolling universe, strategy book, lifecycle
// policy, label accumulators and the round barrier.
func (rt *replayRun) buildAccounting() (err error) {
	rt.rolling, err = newRunnerRollingUniverse(rt.c, rt.plan)
	if err != nil {
		return err
	}
	if rt.c.Mode == Weights {
		rt.book, err = backtest.NewBook(rt.c.InitialNAV)
		if err != nil {
			return err
		}
		rt.book.SetSpotSIDs(rt.c.SpotSIDList()...)
		if !isStreamFundingPolicy(rt.c.Manifest.Costs.FundingPolicy) {
			rt.book.SetFundingApr(rt.c.Manifest.Costs.FundingApr)
		}
		rt.book.EnableAttribution()
		switch {
		case rt.c.PITDelistPenaltyBps == 0:
			rt.book.SetPITDelistPenaltyBps(defaultPITDelistPenaltyBps)
		case rt.c.PITDelistPenaltyBps > 0:
			rt.book.SetPITDelistPenaltyBps(rt.c.PITDelistPenaltyBps)
		}
		rt.result.UniverseNominal = len(rt.c.Snapshot.Universe.Investable)
		if rt.rolling != nil {
			rt.result.UniverseNominal = rt.rolling.NominalSize()
		}
	}
	rt.pairLegs = rt.c.PITPairs
	if len(rt.pairLegs) == 0 {
		rt.pairLegs = registeredPairLegs(rt.c)
	}
	rt.policy, err = newPolicyRun(rt.c, rt.combo.Columns...)
	if err != nil {
		return err
	}
	if rt.policy == nil {
		if d := rt.c.Manifest.Portfolio.EffectiveDriftThreshold(); d > 0 {
			if rt.book != nil {
				rt.book.SetDriftThreshold(d)
			}
			if account, ok := rt.sink.(*faccount.AccountSink); ok {
				account.DriftThreshold = d
			}
		}
	}
	if rt.policy != nil && rt.book == nil {
		if _, ok := rt.sink.(PolicySink); !ok {
			return errors.New("runner: lifecycle policy requires an allocation-capable sink and explicit position evidence")
		}
	}
	originalPolicyContext := rt.c.PolicyContext
	rt.c.PolicyContext = func(ctx context.Context, p *fportfolio.PortfolioContext) error {
		if originalPolicyContext != nil {
			if err := originalPolicyContext(ctx, p); err != nil {
				return err
			}
		}
		if p.ForceExit == nil {
			p.ForceExit = map[int32]string{}
		}
		for sid := range rt.terminalSIDs {
			p.ForceExit[sid] = "terminal-settlement"
		}
		return nil
	}
	if research.IsHistoryMethod(rt.combo.Method) {
		if rt.combo.Label != "" {
			found := false
			for _, label := range rt.c.Manifest.Labels {
				if label.Name == rt.combo.Label {
					rt.labelSpec = label
					found = true
					break
				}
			}
			if !found {
				return errors.New("runner: history label not declared")
			}
		}
		rt.history, err = research.NewICHistory(256, rt.labelSpec.Name, rt.combo.Columns)
		if err != nil {
			return err
		}
	}
	if len(rt.c.Manifest.Labels) > 0 {
		names := make([]string, len(rt.c.Manifest.Labels))
		for i, label := range rt.c.Manifest.Labels {
			names[i] = label.Name
		}
		rt.acc, err = research.NewAccumulator(append(rt.plan.Outputs(), "score"), names)
		if err != nil {
			return err
		}
	}
	rt.onClose(func(*error) { rt.barrier.Stop(); rt.barrier.Join() })
	return nil
}

// settleLabels resolves evaluations whose label horizon has matured.
func (rt *replayRun) settleLabels(now int64) error {
	for i := 0; i < len(rt.evaluations); {
		e := rt.evaluations[i]
		if e.deadline > now {
			i++
			continue
		}
		evalUniv := e.universe
		if evalUniv.Version == "" {
			evalUniv = rt.c.Snapshot.Universe
		}
		labels := make([]research.Label, 0, len(evalUniv.Evaluation))
		for _, sid := range evalUniv.Evaluation {
			begin := e.begin[sid]
			end := e.end[sid]
			bAt := begin.AtMS
			if bAt <= e.frame.DecisionTime {
				bAt = e.frame.DecisionTime + rt.c.LatencyMS
			}
			bn, en := fcore.Numeric{Validity: fcore.Missing}, fcore.Numeric{Validity: fcore.Missing}
			if begin.Price > 0 {
				bn = fcore.Numeric{Value: begin.Price, Validity: fcore.Valid}
			}
			if end.Price > 0 {
				en = fcore.Numeric{Value: end.Price, Validity: fcore.Valid}
			}
			l, err := research.ReturnLabel(e.label, sid, e.frame.DecisionTime, bAt, bAt+e.label.Horizon, max(bAt+e.label.Horizon, now), bn, en)
			if err != nil {
				return err
			}
			labels = append(labels, l)
		}
		report, err := research.Evaluate(e.frame, evalUniv, labels, research.EvaluationSpec{AsOf: now, PrimaryLabel: e.label.Name, CostRate: rt.c.Manifest.Costs.FeeRate + rt.c.Manifest.Costs.SlippageRate, CurrentWeights: e.weights, PreviousWeights: e.previous, PreviousColumns: e.previousColumns})
		if err != nil {
			return err
		}
		if err = rt.acc.Add(report); err != nil {
			return err
		}
		if rt.history != nil && e.label.Name == rt.labelSpec.Name {
			for _, name := range rt.combo.Columns {
				lm := report.Columns[name].Labels[rt.labelSpec.Name]
				if lm.Pairs >= 2 {
					if err = rt.history.Add(now, research.ICSample{Column: name, Label: rt.labelSpec.Name, DecisionTime: e.frame.DecisionTime, MatureAt: now, AvailableAt: now, IC: lm.IC, RankIC: lm.RankIC, Samples: lm.Pairs}); err != nil {
						return err
					}
				}
			}
		}
		if rt.out != nil {
			if err = rt.out.Evaluation(report); err != nil {
				return err
			}
		}
		copy(rt.evaluations[i:], rt.evaluations[i+1:])
		rt.evaluations[len(rt.evaluations)-1] = nil
		rt.evaluations = rt.evaluations[:len(rt.evaluations)-1]
	}
	return nil
}

// replayChunk opens one archive chunk and runs its rounds.
func (rt *replayRun) replayChunk(ctx context.Context, chunk finput.Chunk) (err error) {
	var input finput.HistoricalInput
	if rt.c.HistoricalInput != nil {
		input, err = rt.c.HistoricalInput.Open(ctx, rt.c.InputRules(), chunk)
	} else {
		input, err = finput.OpenArchiveInput(ctx, rt.c.InputRules(), chunk)
	}
	if err != nil {
		return err
	}
	rt.onClose(func(runErr *error) { *runErr = errors.Join(*runErr, input.Close()) })
	if err = seedArchiveRollingUniverse(rt.c, chunk, rt.rolling); err != nil {
		return err
	}
	if rt.c.ObserveBatch == nil {
		// Run only reads batch records (digest, quotes, funding, rolling universe),
		// so the input may retain the very same Values maps.
		if sharer, ok := input.(interface{ ShareBatchRecords() }); ok {
			sharer.ShareBatchRecords()
		}
	}
	driver := finput.NewReplayInput(input, rt.c.InputRules(), chunk)
	for {
		batch, nextErr := driver.Next(ctx)
		if errors.Is(nextErr, io.EOF) {
			break
		}
		if nextErr != nil {
			return nextErr
		}
		rd := &round{input: input, chunk: chunk, batch: batch}
		if err = rt.begin(ctx, rd); err != nil {
			return err
		}
		stop, err := rt.step(ctx, rd)
		if err != nil {
			return err
		}
		if rt.c.timeline != nil {
			rt.c.timeline.leave()
		}
		if stop {
			break
		}
	}
	if rt.book != nil {
		rt.book.EndChunk()
	}
	if err = input.Close(); err != nil {
		return err
	}
	return nil
}

// begin validates the source decision grid, digests the batch and enters the
// shared timeline.
func (rt *replayRun) begin(ctx context.Context, rd *round) (err error) {
	batch, chunk, input := rd.batch, rd.chunk, rd.input
	now := batch.AtMS
	sourceGrid := int64(0)
	if rt.c.SourceEventDecisions {
		sourceGrid, err = sourceDecisionGrid(rt.c, batch)
		if err != nil {
			return err
		}
		if sourceGrid != 0 && sourceGrid <= rt.lastSourceGrid {
			return errors.New("runner: source decision grid was already evaluated or moved backwards")
		}
	}
	if rt.c.HistoricalInput != nil {
		if hashErr := rt.inputDigest.Add(batch.Records); hashErr != nil {
			return hashErr
		}
	}
	warming := now-rt.c.DecisionDelayMS < chunk.From
	decisionWarming := warming || rt.c.SourceEventDecisions && sourceGrid != 0 && sourceGrid < chunk.From
	rt.result.MaxRawRecords = max(rt.result.MaxRawRecords, input.MaxRetainedRecords())
	if rt.c.timeline != nil {
		if err = rt.c.timeline.enter(ctx, rt.c.timelineIndex, now); err != nil {
			return err
		}
	}
	if err = ctx.Err(); err != nil {
		return err
	}
	rt.lastTime = now
	if rt.rolling != nil && len(batch.Records) > 0 {
		rt.rolling.Observe(batch.Records, now-rt.c.DecisionDelayMS, now, rt.c.Snapshot.ReplayTime)
	}
	// Price availability and explicit funding settlements precede decisions at
	// equal timestamps. Such prices cannot execute that new decision.
	rd.now, rd.sourceGrid, rd.warming, rd.decisionWarming = now, sourceGrid, warming, decisionWarming
	return nil
}

// step runs feed -> settle -> decide for one batch; stop reports bankruptcy.
func (rt *replayRun) step(ctx context.Context, rd *round) (stop bool, err error) {
	if err = rt.feed(ctx, rd); err != nil {
		return false, err
	}
	if stop, err = rt.checkLiquidation(rd); stop || err != nil {
		return stop, err
	}
	if err = rt.settle(ctx, rd); err != nil {
		return false, err
	}
	if err = rt.decisionGrid(rd); err != nil || rd.skip {
		return false, err
	}
	if err = rt.snapshotStage(ctx, rd); err != nil || rd.skip {
		return false, err
	}
	return false, rt.decide(ctx, rd)
}

// feed applies the batch records that precede decisions at equal timestamps:
// execution quotes, funding settlements, terminal settlements, option expiry.
func (rt *replayRun) feed(ctx context.Context, rd *round) (err error) {
	batch, now, warming := rd.batch, rd.now, rd.warming
	if err = rt.feedPrices(ctx, batch, now, warming); err != nil {
		return err
	}
	if err = rt.feedFunding(ctx, batch, now, warming); err != nil {
		return err
	}
	if err = rt.feedSettlements(ctx, batch, now, warming); err != nil {
		return err
	}
	if rt.c.ObserveBatch != nil {
		if err = rt.c.ObserveBatch(ctx, batch); err != nil {
			return err
		}
	}
	return nil
}

func (rt *replayRun) feedPrices(ctx context.Context, batch finput.HistoricalBatch, now int64, warming bool) (err error) {
	for _, r := range batch.Records {
		if r.Series.Source == rt.c.Prices.Source && r.Series.TimeFrame == rt.c.Prices.TimeFrame {
			if r.EventTime > now || r.AvailableAt > now || r.IngestedAt > now {
				return errors.New("runner: execution quote unavailable before publication or receipt")
			}
			n := fcore.Number(r.Series.Values, rt.c.Prices.Field)
			if n.Validity != fcore.Valid || n.Value <= 0 {
				continue
			}
			q := backtest.Quote{AtMS: r.EventTime, AvailableAt: max(r.AvailableAt, r.IngestedAt), Price: n.Value}
			q = withSpread(q, r.Series.Values)
			if old, ok := rt.quotes[r.Series.Sid]; ok && old.AtMS > q.AtMS {
				continue
			}
			rt.quotes[r.Series.Sid] = q
			if rt.book != nil && !warming {
				if err = rt.book.Mark(r.Series.Sid, q, now); err != nil {
					return err
				}
			}
			if observer, ok := rt.sink.(QuoteObserver); ok && !warming {
				if err = observer.ObserveQuote(ctx, r.Series.Sid, q, now); err != nil {
					return err
				}
			}
			for _, e := range rt.evaluations {
				if q.AtMS >= e.frame.DecisionTime+rt.c.LatencyMS && q.AtMS <= e.frame.DecisionTime+rt.c.ExpiryMS {
					if _, ok := e.begin[r.Series.Sid]; !ok {
						e.begin[r.Series.Sid] = q
						e.deadline = max(e.deadline, q.AtMS+e.label.Horizon+rt.c.LabelWaitMS)
					}
				}
				begin, ok := e.begin[r.Series.Sid]
				if ok && q.AtMS == begin.AtMS+e.label.Horizon {
					e.end[r.Series.Sid] = q
				}
			}
		}
	}
	return nil
}

func (rt *replayRun) feedFunding(ctx context.Context, batch finput.HistoricalBatch, now int64, warming bool) (err error) {
	for _, r := range batch.Records {
		if r.Series.Source == rt.c.FundingSource && isStreamFundingPolicy(rt.c.Manifest.Costs.FundingPolicy) {
			if rt.c.isSpotSID(r.Series.Sid) {
				continue
			}
			if r.AvailableAt > now || r.IngestedAt > now || r.EventTime != now {
				return errors.New("runner: funding settlement unavailable or delivered late")
			}
			n := fcore.Number(r.Series.Values, "rate")
			if n.Validity != fcore.Valid {
				return errors.New("runner: invalid funding rate")
			}
			f := backtest.Funding{ID: fmt.Sprintf("%s:%d:%d", r.Series.Source, r.Series.Sid, r.EventTime), SID: r.Series.Sid, AtMS: r.EventTime, AvailableAt: max(r.AvailableAt, r.IngestedAt), Rate: n.Value}
			if observer, ok := rt.sink.(FundingObserver); ok && !warming {
				skipFlatUnmarked := false
				if rt.c.HistoricalInput != nil || rt.c.Manifest.Costs.FundingPolicy == "storage" {
					if accSink, isAcc := rt.sink.(*faccount.AccountSink); isAcc {
						ready, readyErr := accSink.HasMarkOrActiveExposure(ctx, r.Series.Sid)
						if readyErr != nil {
							return readyErr
						}
						skipFlatUnmarked = !ready
					}
				}
				if !skipFlatUnmarked {
					if err = observer.ObserveFunding(ctx, f, now); err != nil {
						return err
					}
				}
			}
			if rt.book != nil && !warming {
				if (rt.c.HistoricalInput != nil || rt.c.Manifest.Costs.FundingPolicy == "storage") && !rt.book.HasMark(r.Series.Sid) && rt.book.State().Quantities[r.Series.Sid] == 0 {
					continue
				}
				if err = rt.book.ApplyFunding(f, now); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func (rt *replayRun) feedSettlements(ctx context.Context, batch finput.HistoricalBatch, now int64, warming bool) (err error) {
	if rt.c.TerminalSettlementSource != "" && !warming {
		for _, r := range batch.Records {
			if r.Series.Source != rt.c.TerminalSettlementSource {
				continue
			}
			e, parseErr := faccount.TerminalRecord(r, now)
			if parseErr != nil {
				return parseErr
			}
			if rt.book != nil {
				if _, err = rt.book.ApplyTerminalSettlement(e, now); err != nil {
					return err
				}
			} else {
				observer, ok := rt.sink.(interface {
					ObserveTerminalSettlementRecord(context.Context, fstore.VersionRecord, int64) error
				})
				if !ok {
					return errors.New("runner: terminal settlement requires paper account sink")
				}
				if err = observer.ObserveTerminalSettlementRecord(ctx, r, now); err != nil {
					return err
				}
			}
			rt.terminalSIDs[e.SID] = true
			delete(rt.quotes, e.SID)
		}
	}
	if rt.c.OptionExpirySource != "" && !warming {
		observer, ok := rt.sink.(interface {
			ObserveOptionExpiryRecord(context.Context, fstore.VersionRecord, int64) error
		})
		if !ok {
			return errors.New("runner: option expiry requires account-backed Events sink")
		}
		for _, r := range batch.Records {
			if r.Series.Source == rt.c.OptionExpirySource {
				if err = observer.ObserveOptionExpiryRecord(ctx, r, now); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

// checkLiquidation writes the strategy off when marks left NAV <= 0.
func (rt *replayRun) checkLiquidation(rd *round) (bool, error) {
	now, warming := rd.now, rd.warming
	if rt.book != nil && !warming && !rt.book.Liquidated() {
		if nav := rt.book.State().NAV; nav <= 0 {
			rt.result.Liquidated, rt.result.LiquidatedAtMS, rt.result.LiquidatedCause = true, now, core.LiquidationEquityDepleted
			rt.result.LiquidatedNAV = rt.book.Liquidate()
			rt.result.WindowEndMS = windowEndMS(rt.c.Chunks)
			rt.result.LiquidatedReason = fmt.Sprintf("strategy NAV %.6f <= 0 at %d, positions closed at the last marks, exit", rt.result.LiquidatedNAV, now)
			rt.pending, rt.policyPending = nil, nil
			if navOut, ok := rt.out.(NavOutput); ok {
				if err := navOut.Nav(rt.book.State(), now); err != nil {
					return false, err
				}
			}
			return true, nil
		}
	}
	return false, nil
}

// settle executes or expires the pending policy proposal and target portfolio
// against the quotes visible now, then resolves matured labels.
func (rt *replayRun) settle(ctx context.Context, rd *round) (err error) {
	now := rd.now
	if err = rt.settlePolicy(ctx, now); err != nil {
		return err
	}
	if err = rt.settleTargets(ctx, now); err != nil {
		return err
	}
	return rt.settleLabels(now)
}

func (rt *replayRun) settlePolicy(ctx context.Context, now int64) (err error) {
	if rt.policyPending != nil {
		if now >= rt.policyPending.spec.ExpireAt {
			rt.policyPending = nil
			rt.result.Skipped++
		} else {
			rt.policyPending, err = rt.policy.refresh(ctx, rt.c, rt.policyPending, rt.sink, rt.book, rt.quotes, now)
			if err != nil {
				return err
			}
			ready, readyErr := proposalReady(ctx, rt.sink, rt.policyPending, rt.policy.previous, rt.quotes, now, rt.c.Snapshot.Universe.Tracked, rt.book)
			if readyErr != nil {
				return readyErr
			}
			if ready {
				var receipt account.PolicyReceipt
				if rt.book != nil {
					receipt, err = rt.book.AcceptProposal(rt.policyPending.proposal, rt.policyPending.version, rt.policyPending.cursor, rt.quotes, now, rt.c.Manifest.Costs.FeeRate, rt.c.Manifest.Costs.SlippageRate)
				} else {
					receipt, err = rt.sink.(PolicySink).AcceptProposal(ctx, rt.policyPending.proposal, rt.policyPending.version, rt.policyPending.cursor, copyQuotes(rt.quotes), now)
				}
				if receipt.Accepted {
					if acceptErr := rt.policy.accepted(rt.policyPending); acceptErr != nil {
						return acceptErr
					}
					if rt.policyPending.proposal.Target != nil {
						rt.result.Executions++
						rt.result.TargetsAccepted++
						state := rt.bookState()
						if source, ok := rt.sink.(StateSource); ok {
							state, err = source.StrategyState(ctx, now)
							if err != nil {
								return err
							}
						}
						if outputErr := emitAllocationAccepted(rt.out, rt.policyPending.proposal.Target, state, now); outputErr != nil {
							return outputErr
						}
					}
					rt.policyPending = nil
				}
				if errors.Is(err, account.ErrPolicyEvidenceChanged) {
					err = nil
				}
				if err != nil {
					return err
				}
				if receipt.SendError != nil {
					return receipt.SendError
				}
			}
		}
	}
	return nil
}

func (rt *replayRun) settleTargets(ctx context.Context, now int64) (err error) {
	if rt.pending != nil {
		sp := rt.pending.Spec()
		if now >= sp.ExpireAt {
			rt.pending = nil
			rt.result.Skipped++
		} else if now >= sp.ExecutableAt {
			ready := true
			effective, err := rt.pending.EffectiveTargets(rt.executed)
			if err != nil {
				return err
			}
			targetsToExecute := effective
			if sp.Mode == fportfolio.Patch {
				targetsToExecute = rt.pending.Targets()
			}
			for sid := range targetsToExecute {
				settled, err := terminalQuoteExempt(ctx, rt.sink, rt.book, sid, targetsToExecute[sid] == 0)
				if !settled && err == nil {
					settled, err = optionQuoteExempt(ctx, rt.sink, sid, targetsToExecute[sid] == 0, now)
				}
				if err != nil {
					return err
				}
				if settled {
					continue
				}
				q, ok := rt.quotes[sid]
				if !ok || q.AtMS < sp.ExecutableAt || q.AvailableAt > now {
					ready = false
				}
			}
			if ready {
				if rt.sink != nil {
					if err = rt.sink.ProcessSnapshot(ctx, rt.pending, copyQuotes(rt.quotes), now); err != nil {
						return err
					}
				}
				if rt.c.Mode == Weights {
					if err = rt.book.Execute(rt.pending, rt.quotes, now, rt.c.Manifest.Costs.FeeRate, rt.c.Manifest.Costs.SlippageRate); err != nil {
						return err
					}
				}
				rt.result.Executions++
				rt.result.TargetsAccepted++
				rt.executed, err = fportfolio.NewTargetPortfolio(sp, effective)
				if err != nil {
					return err
				}
				if rt.out != nil {
					state := rt.bookState()
					if source, ok := rt.sink.(StateSource); ok {
						state, err = source.StrategyState(ctx, now)
						if err != nil {
							return err
						}
					}
					if err = emitTargetAccepted(rt.out, rt.pending, state, now); err != nil {
						return err
					}
				}
				rt.pending = nil
			}
		}
	}
	return nil
}

// decisionGrid decides whether this batch closes a decision grid.
func (rt *replayRun) decisionGrid(rd *round) error {
	now, chunk, sourceGrid := rd.now, rd.chunk, rd.sourceGrid
	grid := now - rt.c.DecisionDelayMS
	gridOffset := chunk.From
	if rt.policy != nil {
		gridOffset = 0
	}
	if origin := barGridOrigin(rt.c.DecisionInterval); origin != 0 {
		// multi-day bars (3d, 1w ...) close on the engine's own origin (1970-01-02 / 01-05), not on epoch multiples
		gridOffset = origin
	}
	decisionBatch := grid > 0 && (grid-gridOffset)%rt.c.DecisionInterval == 0
	if rt.c.SourceEventDecisions {
		grid = sourceGrid
		decisionBatch = grid > 0
	}
	rd.grid = grid
	if !decisionBatch {
		rd.skip = true
	}
	return nil
}

// snapshotStage forms the round snapshot: rolling universe reconstitution,
// barrier freeze, the point-in-time universe reduction and the incomplete-round
// policy monitoring. rd.skip is set when the round ends without a decision
// (paused, incomplete or empty universe).
func (rt *replayRun) snapshotStage(ctx context.Context, rd *round) error {
	now, grid := rd.now, rd.grid
	spec := rt.c.Snapshot
	spec.GridTime = grid
	spec.DecisionTime = now
	if spec.ReplayTime != 0 {
		spec.ReplayTime = now
	}
	visible, err := rd.input.Visible(ctx, grid, now, spec.ReplayTime)
	if err != nil {
		return err
	}
	rollingDiag, err := rt.rollingUniverse(ctx, rd, &spec, visible)
	if err != nil || rd.skip {
		return err
	}
	snapshot, freezeErr, err := rt.freezeSnapshot(ctx, spec, grid, now, visible)
	if err != nil {
		return err
	}
	at := &snapshotAttempt{spec: spec, snapshot: snapshot, err: freezeErr}
	if err = rt.reducePIT(ctx, rd, at, visible); err != nil {
		return err
	}
	if at.paused {
		rd.skip = true
		return nil
	}
	if errors.Is(at.err, fcore.ErrSnapshotIncomplete) {
		if err = rt.monitorIncomplete(ctx, rd, at.spec, at.err); err != nil {
			return err
		}
		rd.skip = true
		return nil
	}
	if at.err != nil {
		return at.err
	}
	rd.spec, rd.snapshot, rd.visible, rd.rollingDiag, rd.pitDiag = at.spec, at.snapshot, visible, rollingDiag, at.pitDiag
	return nil
}

// snapshotAttempt carries the barrier freeze outcome through the PIT reduction.
type snapshotAttempt struct {
	spec     fcore.SnapshotSpec
	snapshot *fcore.Snapshot
	err      error // soft: factor.ErrSnapshotIncomplete or another freeze error
	pitDiag  *fportfolio.Diagnostic
	paused   bool
}

// rollingUniverse reconstitutes the point-in-time rolling universe into spec,
// closes held names that died and pauses the round (rd.skip) when fewer than
// two investable names remain.
func (rt *replayRun) rollingUniverse(ctx context.Context, rd *round, spec *fcore.SnapshotSpec, visible []fstore.VersionRecord) (rollingDiag *fportfolio.Diagnostic, err error) {
	now, grid, decisionWarming := rd.now, rd.grid, rd.decisionWarming
	if rt.rolling != nil {
		rt.rolling.Observe(visible, grid, now, spec.ReplayTime)
		alive := rollingAliveSIDs(rt.plan, rt.rolling.Candidates(), visible, grid, now, spec.ReplayTime)
		rolledUniv, reconstituted := rt.rolling.Select(grid, alive, decisionWarming)
		spec.Universe = rolledUniv
		spec.TrackedQuotesOnly = false
		if !decisionWarming {
			if deadHeld := rollingDeadHeldSIDs(rt.book, rt.pending, rt.executed, rt.policy, rolledUniv.Investable, alive); len(deadHeld) > 0 {
				exited := rt.book.ExitAtLastMark(deadHeld, rt.c.Manifest.Costs.FeeRate, rt.c.Manifest.Costs.SlippageRate)
				if rt.pending, err = backtest.DropTargets(rt.pending, deadHeld); err != nil {
					return nil, err
				}
				if rt.executed, err = backtest.DropTargets(rt.executed, deadHeld); err != nil {
					return nil, err
				}
				rt.result.DelistExits += len(exited)
				if rt.policy != nil {
					if forgetter, ok := rt.policy.policy.(fportfolio.AssetForgetter); ok {
						if _, external := rt.sink.(PolicySink); !external {
							if rt.policyPending != nil {
								rt.result.Skipped++
								rt.policyPending = nil
							}
							if err = rt.book.ForgetPolicyAssets(deadHeld, forgetter.ForgetAssets); err != nil {
								return nil, err
							}
						}
					}
				}
			}
			if reconstituted {
				rt.pitAlive = len(rolledUniv.Investable)
				rollingDiag = &fportfolio.Diagnostic{Code: "rolling-universe-reconstitute", Detail: "reconstituted point-in-time liquid universe"}
			}
			if len(rolledUniv.Investable) < 2 {
				if len(rolledUniv.Tracked) > 0 {
					warmSpec := *spec
					warmSpec.Universe = fcore.Universe{
						Version:    rolledUniv.Version + "#warm",
						Investable: rolledUniv.Tracked,
						Reference:  rolledUniv.Tracked,
						Tradable:   rolledUniv.Tracked,
						Evaluation: rolledUniv.Tracked,
						Tracked:    rolledUniv.Tracked,
						Static:     false,
					}
					warmReq, reqErr := requirements(rt.plan, warmSpec, grid)
					if reqErr != nil {
						return nil, reqErr
					}
					warmToken, wErr := rt.barrier.Begin(ctx, rt.plan.Hash(), warmSpec, warmReq, now+rt.c.ExpiryMS)
					if wErr == nil {
						warmReqSet := make(map[fcore.StreamKey]bool, len(warmReq))
						for _, r := range warmReq {
							warmReqSet[fcore.StreamKey{SID: r.SID, Source: r.Source, TimeFrame: r.TimeFrame}] = true
						}
						for _, r := range visible {
							if warmReqSet[fcore.StreamKey{SID: r.Series.Sid, Source: r.Series.Source, TimeFrame: r.Series.TimeFrame}] {
								_ = rt.barrier.Observe(warmToken, r, now)
							}
						}
						if warmSnap, fErr := rt.barrier.Freeze(warmToken, now); fErr == nil {
							_, _ = rt.engine.evaluate(ctx, warmSnap)
						}
					}
				}
				rt.result.PausedPeriods++
				rd.skip = true
				return
			}
		} else if len(rolledUniv.Investable) == 0 {
			rd.skip = true
			return
		}
	}
	return rollingDiag, nil
}

// freezeSnapshot opens a barrier round for spec, feeds the visible records and
// freezes it. freezeErr is the soft freeze outcome (for example an incomplete
// snapshot); err reports hard failures.
func (rt *replayRun) freezeSnapshot(ctx context.Context, spec fcore.SnapshotSpec, grid, now int64, visible []fstore.VersionRecord) (snapshot *fcore.Snapshot, freezeErr, err error) {
	req, reqErr := requirements(rt.plan, spec, grid)
	if reqErr != nil {
		return nil, nil, reqErr
	}
	requested := map[fcore.StreamKey]bool{}
	for _, r := range req {
		requested[fcore.StreamKey{SID: r.SID, Source: r.Source, TimeFrame: r.TimeFrame}] = true
	}
	token, err := rt.barrier.Begin(ctx, rt.plan.Hash(), spec, req, now+rt.c.ExpiryMS)
	if err != nil {
		return nil, nil, err
	}
	for _, r := range visible {
		if !requested[fcore.StreamKey{SID: r.Series.Sid, Source: r.Series.Source, TimeFrame: r.Series.TimeFrame}] {
			continue
		}
		if err = rt.barrier.Observe(token, r, now); err != nil {
			return nil, nil, err
		}
	}
	snapshot, freezeErr = rt.barrier.Freeze(token, now)
	if freezeErr == nil {
		rt.pitAlive = len(spec.Universe.Investable) // complete snapshot: the whole pool is alive
	}
	return snapshot, freezeErr, nil
}

// reducePIT handles an incomplete freeze in weights mode: instruments without
// input are dropped from the decision universe (or the whole period is paused)
// and the snapshot is re-frozen over the survivors.
func (rt *replayRun) reducePIT(ctx context.Context, rd *round, at *snapshotAttempt, visible []fstore.VersionRecord) error {
	now, grid, decisionWarming := rd.now, rd.grid, rd.decisionWarming
	spec, snapshot, err := at.spec, at.snapshot, at.err
	var pitDiag *fportfolio.Diagnostic
	pausedSkip := false
	if errors.Is(err, fcore.ErrSnapshotIncomplete) && rt.book != nil && rt.c.PITMinUniverseRatio >= 0 {
		var incomplete *fcore.SnapshotIncompleteError
		if errors.As(err, &incomplete) {
			var reduced fcore.Universe
			var dropped []int32
			var ok, allPaused bool
			if len(rt.pairLegs) > 0 {
				reduced, dropped, allPaused, ok = pitReducePairs(spec.Universe, incomplete.Status, rt.pairLegs)
			} else {
				reduced, dropped, ok = pitReduceUniverse(spec.Universe, incomplete.Status, rt.c.PITMinUniverseRatio, rt.pitAlive)
			}
			// 081/083: under the lifecycle policy only instruments never seen (not yet listed, never held) are
			// dropped without further ado. Seen ones (delisted / gapped) are dropped too when the policy can
			// scrub its checkpoint (AssetForgetter) and the Book is the evidence source: the Book closes them
			// at the last mark and the checkpoint / previous allocation forget them (forgetDropped).
			scrubPolicy := false
			if ok && rt.policy != nil && !rt.book.NeverSeenAll(dropped) {
				_, forgets := rt.policy.policy.(fportfolio.AssetForgetter)
				_, external := rt.sink.(PolicySink)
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
				if rt.policyPending != nil {
					// computed against a universe that still held the dropped instruments
					rt.result.Skipped++
					rt.policyPending = nil
				}
				return rt.book.ForgetPolicyAssets(dropped, rt.policy.policy.(fportfolio.AssetForgetter).ForgetAssets)
			}
			tiny := ok && len(rt.pairLegs) == 0 && len(reduced.Investable) < 2
			if ok && (len(reduced.Investable) == 0 || tiny) {
				// 070: every leg of every pair is gone (or, weights mode, fewer than 2 instruments survive a
				// gate-passing reduction): close what is held, pause, skip the period without counting it as
				// incomplete
				rt.pitAlive = len(reduced.Investable)
				if !decisionWarming {
					if tiny {
						rt.result.UniverseDrops += len(dropped)
						rt.result.UniverseDropDecisions++
						if rt.result.DroppedBySID == nil {
							rt.result.DroppedBySID = map[int32]int{}
						}
						for _, sid := range dropped {
							rt.result.DroppedBySID[sid]++
						}
					}
					exited := rt.book.ExitAtLastMark(dropped, rt.c.Manifest.Costs.FeeRate, rt.c.Manifest.Costs.SlippageRate)
					if rt.pending, err = backtest.DropTargets(rt.pending, dropped); err != nil {
						return err
					}
					if rt.executed, err = backtest.DropTargets(rt.executed, dropped); err != nil {
						return err
					}
					rt.result.DelistExits += len(exited)
					rt.result.PausedPeriods++
					if err = forgetDropped(); err != nil {
						return err
					}
				}
				pausedSkip, ok = true, false
			}
			if ok {
				if !decisionWarming && allPaused {
					rt.result.PausedPeriods++
				}
				pitSpec := spec
				pitSpec.Universe = reduced
				pitReqs, pitReqErr := requirements(rt.plan, pitSpec, grid)
				if pitReqErr != nil {
					return pitReqErr
				}
				pitToken, beginErr := rt.barrier.Begin(ctx, rt.plan.Hash(), pitSpec, pitReqs, now+rt.c.ExpiryMS)
				if beginErr != nil {
					return beginErr
				}
				pitRequested := map[fcore.StreamKey]bool{}
				for _, r := range pitReqs {
					pitRequested[fcore.StreamKey{SID: r.SID, Source: r.Source, TimeFrame: r.TimeFrame}] = true
				}
				for _, r := range visible {
					if !pitRequested[fcore.StreamKey{SID: r.Series.Sid, Source: r.Series.Source, TimeFrame: r.Series.TimeFrame}] {
						continue
					}
					if observeErr := rt.barrier.Observe(pitToken, r, now); observeErr != nil {
						return observeErr
					}
				}
				pitSnap, pitErr := rt.barrier.Freeze(pitToken, now)
				if pitErr == nil {
					snapshot, err, spec = pitSnap, nil, pitSpec
					rt.pitAlive = len(reduced.Investable) // accepted: the next gate compares against this survivor count
					var exited []int32
					if !decisionWarming {
						exited = rt.book.ExitAtLastMark(dropped, rt.c.Manifest.Costs.FeeRate, rt.c.Manifest.Costs.SlippageRate)
						if rt.pending, err = backtest.DropTargets(rt.pending, dropped); err != nil {
							return err
						}
						if rt.executed, err = backtest.DropTargets(rt.executed, dropped); err != nil {
							return err
						}
						rt.result.UniverseDrops += len(dropped)
						rt.result.UniverseDropDecisions++
						rt.result.DelistExits += len(exited)
						if err = forgetDropped(); err != nil {
							return err
						}
						if rt.result.DroppedBySID == nil {
							rt.result.DroppedBySID = map[int32]int{}
						}
						for _, sid := range dropped {
							rt.result.DroppedBySID[sid]++
						}
						if len(rt.result.UniverseDropLog) < maxUniverseDropLog {
							rt.result.UniverseDropLog = append(rt.result.UniverseDropLog, UniverseDropItem{GridTime: grid, Dropped: dropped, Exited: exited})
						}
					}
					pitDiag = &fportfolio.Diagnostic{Code: "pit-universe-drop", Detail: fmt.Sprintf("dropped %d instruments without input at this grid: %v", len(dropped), dropped)}
				} else {
					err = pitErr
				}
			}
		}
	}
	at.spec, at.snapshot, at.err, at.pitDiag, at.paused = spec, snapshot, err, pitDiag, pausedSkip
	return nil
}

// monitorIncomplete runs the policy expiry/hard-exit monitoring step for a
// round whose snapshot stayed incomplete.
func (rt *replayRun) monitorIncomplete(ctx context.Context, rd *round, spec fcore.SnapshotSpec, err error) error {
	now, grid, decisionWarming := rd.now, rd.grid, rd.decisionWarming
	if !decisionWarming {
		rt.result.Incomplete++
		var incomplete *fcore.SnapshotIncompleteError
		if errors.As(err, &incomplete) {
			recordIncompleteStreams(&rt.result, rt.incompleteIndexes, incomplete.Status, grid)
		}
		if rt.policy != nil {
			evidence, evidenceErr := policyEvidence(ctx, rt.sink, rt.book, now)
			if evidenceErr != nil {
				return evidenceErr
			}
			rt.sequence = max(rt.sequence+1, evidence.PlanSequence+1)
			nav := rt.c.InitialNAV
			if rt.book != nil {
				nav = rt.bookState().NAV
			}
			if source, ok := rt.sink.(BudgetSource); ok {
				nav, evidenceErr = source.StrategyNAV(ctx, now)
				if evidenceErr != nil {
					return evidenceErr
				}
			}
			monitor, monitorErr := policyMonitoringFrame(rt.plan.Hash(), grid, now, evidence)
			if monitorErr != nil {
				return monitorErr
			}
			sp := rt.engine.portfolioSpec(monitor, spec.Universe, rt.sequence, nav, now+rt.c.LatencyMS, now+rt.c.ExpiryMS)
			candidate, candidateErr := rt.policy.propose(ctx, rt.c, monitor, spec.Universe, nil, sp, grid, evidence, rt.quotes, true)
			if candidateErr != nil {
				return candidateErr
			}
			if err := emitAllocationDecision(rt.out, monitor, candidate.proposal.Target, append(candidate.proposal.Reasons, fportfolio.Diagnostic{Code: "policy-monitor-incomplete", Detail: "only expiry and hard exits checked; no ordinary ranking step"})); err != nil {
				return err
			}
			if !candidate.noop {
				rt.policyPending = candidate
			}
		}
	}
	return nil
}

// decide evaluates the frame and, outside warmup, builds the portfolio and
// records the pending target / policy proposal and label evaluations.
func (rt *replayRun) decide(ctx context.Context, rd *round) error {
	now, grid := rd.now, rd.grid
	frame, err := rt.engine.evaluate(ctx, rd.snapshot)
	if err != nil {
		return err
	}
	if rt.policy != nil {
		rt.policy.observeSnapshot(rt.c, rt.plan, rd.snapshot, rd.visible, rt.quotes, grid, now)
	}
	if rt.c.SourceEventDecisions {
		rt.lastSourceGrid = grid
	}
	rt.result.MaxRetainedValues = max(rt.result.MaxRetainedValues, rt.engine.session.RetainedValues())
	if rd.decisionWarming {
		return nil
	}
	dec, err := rt.buildDecision(ctx, rd, frame)
	if err != nil {
		return err
	}
	policyWeights, err := rt.recordDecision(ctx, rd, dec)
	if err != nil {
		return err
	}
	return rt.trackEvaluations(rd, dec, policyWeights)
}

// decision is the outcome of buildDecision: the combined frame, the portfolio
// of the plan builder (nil when it produced none), diagnostics, evidence and NAV.
type decision struct {
	frame    fcore.Frame
	p        *fportfolio.TargetPortfolio
	diags    []fportfolio.Diagnostic
	evidence fportfolio.PortfolioEvidence
	nav      float64
}

// buildDecision samples exposure, combines columns and builds the portfolio
// for the current round.
func (rt *replayRun) buildDecision(ctx context.Context, rd *round, frame fcore.Frame) (dec decision, err error) {
	now, spec, rollingDiag, pitDiag := rd.now, rd.spec, rd.rollingDiag, rd.pitDiag
	if rt.book != nil {
		rt.book.SampleExposure()
	}
	if navOut, ok := rt.out.(NavOutput); ok && rt.book != nil {
		if err := navOut.Nav(rt.book.State(), now); err != nil {
			return dec, err
		}
	}
	frame, diags, err := rt.engine.combine(frame, spec.Universe, rt.history)
	if err != nil {
		return dec, err
	}
	rt.sequence++
	nav := rt.c.InitialNAV
	if rt.book != nil {
		nav = rt.bookState().NAV
	}
	if source, ok := rt.sink.(BudgetSource); ok && (rt.c.Mode == Trade || rt.c.Mode == Events) {
		nav, err = source.StrategyNAV(ctx, now)
		if err != nil {
			return dec, err
		}
	}
	var evidence fportfolio.PortfolioEvidence
	if rt.policy != nil {
		evidence, err = policyEvidence(ctx, rt.sink, rt.book, now)
		if err != nil {
			return dec, err
		}
		rt.sequence = max(rt.sequence, evidence.PlanSequence+1)
	}
	p, pdiag, err := rt.engine.buildPortfolio(frame, spec.Universe, rt.sequence, nav, now+rt.c.LatencyMS, now+rt.c.ExpiryMS)
	if err != nil {
		return dec, err
	}
	diags = append(diags, pdiag...)
	if rt.rolling != nil && rt.policy == nil {
		var rdiag []fportfolio.Diagnostic
		pSpec := rt.engine.portfolioSpec(frame, spec.Universe, rt.sequence, nav, now+rt.c.LatencyMS, now+rt.c.ExpiryMS)
		p, rdiag, err = ensureRollingGracefulExit(p, rt.executed, rt.book, spec.Universe, pSpec)
		if err != nil {
			return dec, err
		}
		diags = append(diags, rdiag...)
	}
	if rollingDiag != nil {
		diags = append(diags, *rollingDiag)
	}
	if pitDiag != nil {
		diags = append(diags, *pitDiag)
	}
	dec = decision{frame: frame, p: p, diags: diags, evidence: evidence, nav: nav}
	return dec, nil
}

// recordDecision emits the decision, stores the new pending target or policy
// proposal and returns the weights label evaluation should attribute (policy).
func (rt *replayRun) recordDecision(ctx context.Context, rd *round, dec decision) (policyWeights map[int32]float64, err error) {
	now, grid, spec := rd.now, rd.grid, rd.spec
	frame, p, diags, evidence, nav := dec.frame, dec.p, dec.diags, dec.evidence, dec.nav
	rt.result.Decisions++
	if rt.book != nil {
		rt.result.UniverseDecisions++
	}
	if rt.policy != nil {
		portfolioSpec := rt.engine.portfolioSpec(frame, spec.Universe, rt.sequence, nav, now+rt.c.LatencyMS, now+rt.c.ExpiryMS)
		proposal, proposalErr := rt.policy.propose(ctx, rt.c, frame, spec.Universe, p, portfolioSpec, grid, evidence, rt.quotes, false)
		if proposalErr != nil {
			return nil, proposalErr
		}
		diags = append(diags, proposal.proposal.Reasons...)
		if outputErr := emitAllocationDecision(rt.out, frame, proposal.proposal.Target, diags); outputErr != nil {
			return nil, outputErr
		}
		if proposal.proposal.Target == nil {
			policyWeights = rt.previousWeights
		} else {
			effective, effectiveErr := proposal.proposal.Target.EffectiveAllocations(rt.policy.previous)
			if effectiveErr != nil {
				return nil, effectiveErr
			}
			valued, valueErr := fportfolio.NewPortfolioTarget(proposal.proposal.Target.Spec(), effective)
			if valueErr != nil {
				return nil, valueErr
			}
			policyWeights = allocationWeights(valued, rt.quotes)
		}
		if rt.policyPending != nil {
			rt.result.Skipped++
		}
		rt.policyPending = proposal
		if proposal.noop {
			rt.policyPending = nil
			rt.result.Skipped++
		}
	} else if rt.out != nil {
		if err = rt.out.Decision(fcore.CloneFrame(frame), p, diags); err != nil {
			return nil, err
		}
	}
	if rt.policy == nil && p != nil {
		if rt.pending != nil {
			rt.result.Skipped++
		}
		rt.pending = p
	} else if rt.policy == nil {
		rt.result.Skipped++
	}
	return policyWeights, nil
}

// trackEvaluations registers one pending label evaluation per declared label.
func (rt *replayRun) trackEvaluations(rd *round, dec decision, policyWeights map[int32]float64) error {
	now, spec, frame, p := rd.now, rd.spec, dec.frame, dec.p
	if rt.acc != nil {
		if len(rt.evaluations)+len(rt.c.Manifest.Labels) > rt.c.MaxPending {
			return errors.New("runner: pending label bound exceeded")
		}
		var weights map[int32]float64
		if p != nil {
			weights = p.Targets()
		}
		if rt.policy != nil {
			weights = policyWeights
		}
		evalUniv := rt.c.Snapshot.Universe
		if rt.rolling != nil {
			evalUniv = spec.Universe
		}
		for _, label := range rt.c.Manifest.Labels {
			e := &evaluation{label: label, frame: frame, universe: evalUniv, begin: map[int32]backtest.Quote{}, end: map[int32]backtest.Quote{}, previous: rt.previousWeights, weights: weights, deadline: now + rt.c.ExpiryMS + label.Horizon + rt.c.LabelWaitMS, previousColumns: rt.previousColumns}
			rt.evaluations = append(rt.evaluations, e)
		}
		if weights != nil {
			rt.previousWeights = weights
		}
		rt.previousColumns = fcore.CloneFrame(frame).Values
		rt.result.MaxPendingEvaluations = max(rt.result.MaxPendingEvaluations, len(rt.evaluations))
	}
	return nil
}

// finalizeResult fills the run result once every chunk was replayed.
func (rt *replayRun) finalizeResult(ctx context.Context) (err error) {
	if rt.book != nil && !rt.book.Liquidated() {
		// the last marks already left the account at <= 0 (no decision followed): same bankruptcy, at the last event
		if nav := rt.book.State().NAV; nav <= 0 {
			rt.result.Liquidated, rt.result.LiquidatedAtMS, rt.result.LiquidatedCause = true, rt.lastTime, core.LiquidationEquityDepleted
			rt.result.LiquidatedNAV = rt.book.Liquidate()
			rt.result.WindowEndMS = windowEndMS(rt.c.Chunks)
			rt.result.LiquidatedReason = fmt.Sprintf("strategy NAV %.6f <= 0 at %d (end of the run), positions closed at the last marks, exit", rt.result.LiquidatedNAV, rt.lastTime)
		}
	}
	rt.result.Unresolved = len(rt.evaluations)
	if len(rt.evaluations) > 0 {
		rt.result.UnresolvedByHorizon = map[string]int{}
		for _, e := range rt.evaluations {
			rt.result.UnresolvedByHorizon[e.label.Name]++
		}
	}
	if rt.pending != nil {
		rt.result.Skipped++
	}
	if rt.policyPending != nil {
		rt.result.Skipped++
	}
	rt.result.Book = rt.bookState()
	if rt.book != nil {
		rt.result.PITGapLoss, rt.result.PITDelistLoss = rt.book.PITExitLosses()
		rt.result.Attribution = buildAttribution(rt.book.Attribution(), rt.c.Snapshot.SIDMap)
	}
	if source, ok := rt.sink.(StateSource); ok {
		rt.result.Book, err = source.StrategyState(ctx, rt.lastTime)
		if err != nil {
			return err
		}
	}
	if account, ok := rt.sink.(*faccount.AccountSink); ok {
		snapshot, snapshotErr := account.Account.Snapshot(ctx)
		if snapshotErr != nil {
			return snapshotErr
		}
		rt.result.Account = &snapshot
	}
	if rt.acc != nil {
		rt.result.Summary = rt.acc.Summary()
	}
	if rt.c.Observers != nil && rt.c.Observers.Pairs != nil {
		rt.result.Pairs = rt.c.Observers.Pairs(rt.c.InitialNAV)
		allSkipped := len(rt.result.Pairs) > 0
		for _, p := range rt.result.Pairs {
			rt.result.PairsGrossPnL += p.PnL
			allSkipped = allSkipped && p.Unavailable != ""
		}
		rt.result.AllPairsUnavailable = allSkipped
		if rt.c.InitialNAV > 0 && (rt.result.Book.NAV > 0 || rt.result.Liquidated) {
			rt.result.PairsNAVReturn = fin(rt.result.Book.NAV/rt.c.InitialNAV - 1)
			rt.result.PairsResidual = fin(rt.result.PairsNAVReturn - rt.result.PairsGrossPnL)
		}
	}
	rt.result.NodeCount = rt.plan.NodeCount()
	rt.result.NodeUpdates = rt.engine.session.Updates()
	return nil
}
