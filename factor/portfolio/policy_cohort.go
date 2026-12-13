package fportfolio

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"sort"

	"github.com/banbox/banbot/internal/registry"
)

func cohortOrder(cohorts []PortfolioCohort) {
	sort.Slice(cohorts, func(i, j int) bool {
		if cohorts[i].Expires != cohorts[j].Expires {
			return cohorts[i].Expires < cohorts[j].Expires
		}
		return cohorts[i].ID < cohorts[j].ID
	})
}

// ReconcileCohortContributions distributes only observed aggregate fills.
// Expired contributions absorb reductions first; increases are allocated in
// proportion to accepted unfilled demand, including unresolved expired entry.
func ReconcileCohortContributions(cohorts []PortfolioCohort, positions map[int32]PositionEvidence, grid int64) error {
	cohortOrder(cohorts)
	sidSet := map[int32]bool{}
	for _, cohort := range cohorts {
		for _, x := range cohort.Contributions {
			sidSet[x.SID] = true
		}
	}
	for _, sid := range mapSIDs(sidSet) {
		if err := reconcileCohortSID(cohorts, positions, sid, grid); err != nil {
			return err
		}
	}
	return nil
}

// cohortRef points at one cohort contribution of an asset together with its cohort.
type cohortRef struct {
	x *CohortContribution
	c *PortfolioCohort
}

// reconcileCohortSID reconciles one asset's contributions with its observed position.
func reconcileCohortSID(cohorts []PortfolioCohort, positions map[int32]PositionEvidence, sid int32, grid int64) error {
	actual, e := positionQuantity(positions[sid])
	if e != nil {
		return e
	}
	var refs []cohortRef
	sum := 0.0
	for i := range cohorts {
		for j := range cohorts[i].Contributions {
			x := &cohorts[i].Contributions[j]
			if x.SID == sid {
				refs = append(refs, cohortRef{x, &cohorts[i]})
				sum += mustQuantity(x.Filled)
			}
		}
	}
	// The optional ledger evidence resolves multiple pending plans sharing
	// one aggregate lot. Entry fills are attributed to their original plan;
	// settled reductions still release earliest expiry first.
	events := append([]PositionFillEvidence(nil), positions[sid].FillEvents...)
	sort.SliceStable(events, func(i, j int) bool { return events[i].LedgerCursor < events[j].LedgerCursor })
	for _, event := range events {
		if event.PlanSequence == 0 {
			continue
		}
		amount, err := decimalFloat(event.Quantity)
		if err != nil {
			return err
		}
		if amount == 0 {
			continue
		}
		direction := signed(sum)
		if direction == 0 {
			for _, r := range refs {
				if direction = signed(mustQuantity(r.x.Planned)); direction != 0 {
					break
				}
			}
		}
		if amount*float64(direction) > 0 {
			if err := attributeOriginFill(refs, event, amount, direction, sid, grid); err != nil {
				return err
			}
		} else if remaining := releaseFilled(refs, amount); remaining > 1e-10 {
			return errors.New("factor: cohort reduction exceeds settled contributions")
		}
		sum += amount
	}
	delta := actual - sum
	if math.Abs(delta) < 1e-12 {
		if !positions[sid].PendingUnknown && !positions[sid].IncreasingPending {
			for _, r := range refs {
				r.x.Outstanding = false
			}
		}
		return nil
	}
	side := signed(actual)
	if side == 0 {
		side = signed(sum)
	}
	if delta*float64(side) > 0 {
		if err := allocateAggregateEntry(refs, positions[sid], delta, side, grid); err != nil {
			return err
		}
	} else {
		releaseFilled(refs, delta)
	}
	for _, r := range refs {
		if !positions[sid].PendingUnknown && !positions[sid].IncreasingPending {
			r.x.Outstanding = false
		}
	}
	return nil
}

// originPlanned is the planned quantity of a contribution as seen by the fill's originating plan.
func originPlanned(x *CohortContribution, plan uint64) string {
	if original, ok := x.EntryPlanned[plan]; ok {
		return original
	}
	return x.Planned
}

// attributeOriginFill spreads an entry fill over the contributions of its originating plan in proportion
// to their unfilled demand.
func attributeOriginFill(refs []cohortRef, event PositionFillEvidence, amount float64, direction int, sid int32, grid int64) error {
	demand := 0.0
	for _, r := range refs {
		if r.c.PlanSequence == event.PlanSequence || slices.Contains(r.x.EntrySequences, event.PlanSequence) {
			d := mustQuantity(originPlanned(r.x, event.PlanSequence)) - mustQuantity(r.x.Filled)
			if d*float64(direction) > 0 {
				demand += math.Abs(d)
			}
		}
	}
	if demand+1e-10 < math.Abs(amount) {
		return fmt.Errorf("factor: origin fill exceeds original cohort demand: SID %d plan %d amount %.12g demand %.12g grid %d; reconciliation required", sid, event.PlanSequence, amount, demand, grid)
	}
	for _, r := range refs {
		if r.c.PlanSequence != event.PlanSequence && !slices.Contains(r.x.EntrySequences, event.PlanSequence) {
			continue
		}
		d := mustQuantity(originPlanned(r.x, event.PlanSequence)) - mustQuantity(r.x.Filled)
		if d*float64(direction) > 0 {
			r.x.Filled = floatDecimal(mustQuantity(r.x.Filled) + amount*math.Abs(d)/demand)
		}
	}
	return nil
}

// releaseFilled removes |amount| from the filled quantities, earliest expiry first, and returns what could
// not be released.
func releaseFilled(refs []cohortRef, amount float64) float64 {
	remaining := math.Abs(amount)
	for _, r := range refs {
		q := mustQuantity(r.x.Filled)
		take := math.Min(math.Abs(q), remaining)
		r.x.Filled = floatDecimal(q - math.Copysign(take, q))
		remaining -= take
		if remaining <= 1e-12 {
			break
		}
	}
	return remaining
}

// allocateAggregateEntry distributes an unexplained aggregate increase over the accepted unfilled demand.
func allocateAggregateEntry(refs []cohortRef, pos PositionEvidence, delta float64, side int, grid int64) error {
	// Unresolved entry belongs to accepted old batches. A newly created
	// batch cannot absorb their delayed fills just because it shares SID.
	outstanding := false
	for _, r := range refs {
		if r.x.Outstanding && (mustQuantity(r.x.Planned)-mustQuantity(r.x.Filled))*float64(side) > 0 {
			outstanding = true
		}
	}
	eligible := func(r cohortRef) bool {
		return grid <= r.c.EntryUntil || r.x.Outstanding || pos.IncreasingPending || pos.PendingUnknown
	}
	total := 0.0
	for _, r := range refs {
		d := mustQuantity(r.x.Planned) - mustQuantity(r.x.Filled)
		if d*float64(side) > 0 && (!outstanding || r.x.Outstanding) && eligible(r) {
			total += math.Abs(d)
		}
	}
	if total <= 0 {
		return errors.New("factor: cohort has unexplained aggregate fill; explicit reconciliation required")
	}
	remaining := math.Abs(delta)
	for _, r := range refs {
		d := mustQuantity(r.x.Planned) - mustQuantity(r.x.Filled)
		if d*float64(side) <= 0 || outstanding && !r.x.Outstanding || !eligible(r) {
			continue
		}
		share := math.Min(math.Abs(d), math.Abs(delta)*math.Abs(d)/total)
		r.x.Filled = floatDecimal(mustQuantity(r.x.Filled) + float64(side)*share)
		remaining -= share
	}
	if remaining > 1e-10 {
		return errors.New("factor: aggregate cohort fill exceeds accepted demand; reconciliation required")
	}
	return nil
}

// TransferCohortContributions moves settled ownership, without creating fills.
func TransferCohortContributions(cohorts []PortfolioCohort, grid int64) float64 {
	cohortOrder(cohorts)
	moved := 0.0
	for i := range cohorts {
		if cohorts[i].Expires > grid {
			continue
		}
		for j := range cohorts[i].Contributions {
			old := &cohorts[i].Contributions[j]
			q := mustQuantity(old.Filled)
			if q == 0 {
				continue
			}
			for k := range cohorts {
				if cohorts[k].Created != grid || cohorts[k].Expires <= grid {
					continue
				}
				for l := range cohorts[k].Contributions {
					next := &cohorts[k].Contributions[l]
					d := mustQuantity(next.Planned) - mustQuantity(next.Filled)
					if next.SID != old.SID || signed(d) != signed(q) {
						continue
					}
					amount := math.Min(math.Abs(q), math.Abs(d))
					signedAmount := math.Copysign(amount, q)
					next.Filled = floatDecimal(mustQuantity(next.Filled) + signedAmount)
					old.Filled = floatDecimal(mustQuantity(old.Filled) - signedAmount)
					q -= signedAmount
					moved += amount
				}
			}
		}
	}
	return moved
}

// CohortProposer replaces the whole lifecycle round with a staggered-batch (cohort) proposal.
type CohortProposer interface {
	Propose(p *LifecyclePolicy, c PortfolioContext, s LifecycleState, due bool, round int64) (PortfolioProposal, error)
}

type cohortProposer struct{}

func (cohortProposer) Propose(p *LifecyclePolicy, c PortfolioContext, s LifecycleState, due bool, round int64) (PortfolioProposal, error) {
	return p.proposeCohort(c, s, due, round)
}

// cohortProposers is keyed by TransitionConfig.Mode; modes without an entry run the lifecycle round.
var cohortProposers = registry.New[string, CohortProposer]("factor.policy.cohort")

func init() { cohortProposers.MustRegister("cohort", cohortProposer{}) }

func (p *LifecyclePolicy) proposeCohort(c PortfolioContext, s LifecycleState, due bool, round int64) (PortfolioProposal, error) {
	var reasons []Diagnostic
	if err := ReconcileCohortContributions(s.Cohorts, c.Positions, c.GridTime); err != nil {
		return PortfolioProposal{}, err
	}
	expired := false
	for _, cohort := range s.Cohorts {
		if cohort.Expires <= c.GridTime {
			expired = true
		}
	}
	cfg := p.effectiveConfig(c)
	cooldownSIDs := map[int32]bool{}
	for sid, a := range s.Assets {
		if a != nil && c.GridTime < a.CooldownUntil {
			cooldownSIDs[sid] = true
		}
	}
	sel := &lifeRound{p: p, c: c, s: s, cfg: cfg, cooldown: cooldownSIDs}
	selected, selectionValid, diags, err := sel.selectIdeal()
	if err != nil {
		return PortfolioProposal{}, err
	}
	reasons = append(reasons, diags...)
	if due && selectionValid {
		seeded, err := p.seedCohortBatches(sel, selected, &s, round)
		if err != nil {
			return PortfolioProposal{}, err
		}
		reasons = append(reasons, seeded...)
	}
	moved := TransferCohortContributions(s.Cohorts, c.GridTime)
	if moved > 0 {
		reasons = append(reasons, Diagnostic{"cohort-internal-transfer", fmt.Sprintf("%.12g settled units transferred without external fills or fees", moved)})
	}
	scan := cohortScan{
		targets:   map[int32]Allocation{},
		hard:      map[int32]bool{},
		forced:    map[int32]bool{},
		total:     map[int32]float64{},
		expired:   expired,
		reasons:   reasons,
		resizable: due && selectionValid,
	}
	if err := p.scanCohorts(c, &s, &scan); err != nil {
		return PortfolioProposal{}, err
	}
	targets, hard, reasons := scan.targets, scan.hard, scan.reasons
	if err := p.finalizeCohortTargets(c, &s, &scan); err != nil {
		return PortfolioProposal{}, err
	}
	emit := scan.expired || due && selectionValid
	if emit {
		limits := &lifeRound{p: p, c: c, s: s, reasons: reasons}
		err := limits.runConstraints(cfg, targets, hard)
		reasons = limits.reasons
		if err != nil {
			return PortfolioProposal{}, err
		}
		for sid, target := range targets {
			a := s.Assets[sid]
			if a == nil {
				a = &AssetLifecycle{Direction: signed(mustQuantity(target.Value))}
				s.Assets[sid] = a
			}
			a.Last = target
		}
		if err := p.recordCohortEntries(c, &s, targets); err != nil {
			return PortfolioProposal{}, err
		}
	}
	return p.finish(c, s, targets, reasons, emit)
}

// seedCohortBatches creates the new cohort batch(es) of a due rebalance from the selected weights and
// returns its diagnostics. It updates s.Cohorts, s.LastRound and s.HasRound.
func (p *LifecyclePolicy) seedCohortBatches(sel *lifeRound, selected map[int32]float64, s *LifecycleState, round int64) ([]Diagnostic, error) {
	c, cfg, cooldownSIDs := sel.c, sel.cfg, sel.cooldown
	var reasons []Diagnostic
	var err error
	for sid, w := range selected {
		if life := s.Assets[sid]; life != nil && life.Direction != 0 && signed(w) != life.Direction {
			actual, _ := positionQuantity(c.Positions[sid])
			pending, _ := pendingQuantity(c.Positions[sid])
			if actual != 0 || pending != 0 || c.Positions[sid].PendingUnknown {
				delete(selected, sid)
				reasons = append(reasons, Diagnostic{"reverse-await-flat", fmt.Sprintf("SID %d cohort direction change waits for settled flat position", sid)})
			}
		}
	}
	scores := sel.frameScores()
	if !c.PreserveIdealWeights {
		selected, err = AllocateSelectedContext(selected, cfg, c, scores)
		if err != nil {
			return nil, err
		}
	}
	n := p.config.Transition.PeriodBars / p.config.Rebalance.EveryBars
	if n > 1024 {
		return nil, errors.New("factor: cohort count exceeds bounded state limit")
	}
	count := 1
	if len(s.Cohorts) == 0 && !s.HasRound && p.config.Transition.Startup == "seed-all" {
		count = n
		reasons = append(reasons, Diagnostic{"seed-all", "initial batches use current ranking; no historical fills inferred"})
	}
	for index := 0; index < count; index++ {
		expiry := c.GridTime + int64(p.config.Transition.PeriodBars)*c.BarMillis
		if count > 1 {
			expiry = c.GridTime + int64(index+1)*int64(p.config.Rebalance.EveryBars)*c.BarMillis
		}
		batch := PortfolioCohort{ID: fmt.Sprintf("%d-%d", c.Spec.PlanSequence, index), Created: c.GridTime, Expires: expiry, EntryUntil: c.GridTime + int64(p.config.Transition.EntryWindowBars)*c.BarMillis, PlanSequence: c.Spec.PlanSequence}
		for _, sid := range mapSIDs(selected) {
			if c.ForceExit[sid] != "" || cooldownSIDs[sid] {
				continue
			}
			mark := c.Marks[sid]
			if mark <= 0 {
				return nil, fmt.Errorf("factor: SID %d requires current mark for cohort sizing", sid)
			}
			weight := selected[sid] / float64(n)
			planned, err := ScaleQuantity(floatDecimal(weight*c.Spec.Budget.NAV/mark), 1, 1, c.Positions[sid].Quantum)
			if err != nil {
				return nil, err
			}
			batch.Contributions = append(batch.Contributions, CohortContribution{SID: sid, Planned: planned, Filled: "0", Weight: weight})
		}
		if len(batch.Contributions) > 0 {
			s.Cohorts = append(s.Cohorts, batch)
		}
	}
	s.LastRound = round
	s.HasRound = true
	return reasons, nil
}

// cohortScan carries the per-asset outcome of scanning the cohort book in proposeCohort.
type cohortScan struct {
	targets   map[int32]Allocation
	hard      map[int32]bool
	forced    map[int32]bool
	total     map[int32]float64
	expired   bool
	reasons   []Diagnostic
	resizable bool // a due, valid selection may resize current-nav cohorts
}

// scanCohorts walks every cohort contribution, accumulating the wanted quantity per asset, marking expired
// or force-exited assets and dropping fully released cohorts from s.Cohorts.
func (p *LifecyclePolicy) scanCohorts(c PortfolioContext, s *LifecycleState, scan *cohortScan) error {
	investable := map[int32]bool{}
	for _, sid := range c.Universe.Investable {
		investable[sid] = true
	}
	retained := make([]PortfolioCohort, 0, len(s.Cohorts))
	for _, cohort := range s.Cohorts {
		keep := false
		for j := range cohort.Contributions {
			x := &cohort.Contributions[j]
			e := c.Positions[x.SID]
			if c.GridTime >= cohort.EntryUntil && (e.PendingUnknown || e.IncreasingPending) {
				x.Outstanding = true
				scan.reasons = append(scan.reasons, Diagnostic{"exit-await-reconcile", fmt.Sprintf("SID %d expired cohort entry demand must be cancelled", x.SID)})
			}
			filled := mustQuantity(x.Filled)
			forced := c.ForceExit[x.SID] != "" || !investable[x.SID]
			if a := s.Assets[x.SID]; a != nil {
				h := p.holding(c, x.SID)
				maxAge := holdingMillis(h.MaxBars, h.MaxDuration, c.BarMillis)
				forced = forced || maxAge > 0 && a.FirstFillTime > 0 && c.GridTime-a.FirstFillTime >= maxAge
			}
			if forced {
				scan.hard[x.SID] = true
				scan.forced[x.SID] = true
				scan.expired = true
			}
			if cohort.Expires <= c.GridTime || forced {
				scan.hard[x.SID] = true
				if cohort.Expires > c.GridTime || filled != 0 || x.Outstanding || e.PendingUnknown || e.IncreasingPending {
					keep = true
				}
				scan.targets[x.SID] = Allocation{AbsoluteQuantity, "0"}
				continue
			}
			keep = true
			quantity := filled
			if p.config.Transition.Sizing == "current-nav" && scan.resizable {
				mark := c.Marks[x.SID]
				if mark <= 0 {
					return errors.New("factor: current-nav cohort requires visible mark")
				}
				quantity = x.Weight * c.Spec.Budget.NAV / mark
				x.Planned = floatDecimal(quantity)
			} else if c.GridTime < cohort.EntryUntil && !c.RiskOnly {
				quantity = mustQuantity(x.Planned)
			} else if e.IncreasingPending || e.PendingUnknown {
				scan.reasons = append(scan.reasons, Diagnostic{"exit-await-reconcile", fmt.Sprintf("SID %d expired cohort entry demand must be cancelled", x.SID)})
			}
			scan.total[x.SID] += quantity
		}
		if keep {
			retained = append(retained, cohort)
		}
	}
	s.Cohorts = retained
	return nil
}

// finalizeCohortTargets turns the scanned totals into absolute-quantity targets, zeroing force-exited and
// untracked lifecycle assets and dropping released ones.
func (p *LifecyclePolicy) finalizeCohortTargets(c PortfolioContext, s *LifecycleState, scan *cohortScan) error {
	targets, total := scan.targets, scan.total
	for _, sid := range pruneReleasedLifecycle(c, s) {
		delete(targets, sid)
		delete(total, sid)
	}
	for _, sid := range mapSIDs(total) {
		if scan.forced[sid] {
			targets[sid] = Allocation{AbsoluteQuantity, "0"}
			continue
		}
		quantity, err := ScaleQuantity(floatDecimal(total[sid]), 1, 1, c.Positions[sid].Quantum)
		if err != nil {
			return err
		}
		targets[sid] = Allocation{AbsoluteQuantity, quantity}
	}
	for _, sid := range mapSIDs(s.Assets) {
		if _, ok := targets[sid]; !ok {
			targets[sid] = Allocation{AbsoluteQuantity, "0"}
		}
	}
	return nil
}

// recordCohortEntries stamps the plan sequence and planned entry quantity on contributions that still
// need to grow toward their target.
func (p *LifecyclePolicy) recordCohortEntries(c PortfolioContext, s *LifecycleState, targets map[int32]Allocation) error {
	for i := range s.Cohorts {
		cohort := &s.Cohorts[i]
		if cohort.Expires <= c.GridTime || c.GridTime >= cohort.EntryUntil && p.config.Transition.Sizing != "current-nav" {
			continue
		}
		for j := range cohort.Contributions {
			x := &cohort.Contributions[j]
			actual, _ := positionQuantity(c.Positions[x.SID])
			goal := mustQuantity(targets[x.SID].Value)
			if math.Abs(goal) <= math.Abs(actual) || math.Abs(mustQuantity(x.Planned)) <= math.Abs(mustQuantity(x.Filled)) {
				continue
			}
			if !slices.Contains(x.EntrySequences, c.Spec.PlanSequence) {
				x.EntrySequences = append(x.EntrySequences, c.Spec.PlanSequence)
			}
			if x.EntryPlanned == nil {
				x.EntryPlanned = map[uint64]string{}
			}
			x.EntryPlanned[c.Spec.PlanSequence] = x.Planned
			if len(x.EntrySequences) > 1024 {
				return errors.New("factor: cohort entry provenance exceeds bounded limit")
			}
		}
	}
	return nil
}
