package fportfolio

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"time"

	fcore "github.com/banbox/banbot/factor/core"
	fstore "github.com/banbox/banbot/factor/store"
)

func DecodeLifecycleState(raw json.RawMessage) (LifecycleState, error) {
	var s LifecycleState
	if len(raw) > MaxPortfolioStateBytes {
		return s, errors.New("factor: portfolio checkpoint exceeds size limit")
	}
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &s); err != nil {
			return s, err
		}
		if s.Schema != 1 {
			return s, errors.New("factor: unsupported portfolio state schema")
		}
	}
	if s.Assets == nil {
		s.Assets = map[int32]*AssetLifecycle{}
	}
	if s.AssetIdentities == nil {
		s.AssetIdentities = map[int32]string{}
	}
	if len(s.Assets) > MaxPortfolioActiveAssets {
		return s, errors.New("factor: too many active lifecycle assets")
	}
	return s, nil
}

// ForgetAssets removes the SIDs from the lifecycle checkpoint: asset state, identity and cohort contributions
// (cohorts left without contributions are dropped). An empty checkpoint stays empty.
func (p *LifecyclePolicy) ForgetAssets(raw json.RawMessage, sids []int32) (json.RawMessage, error) {
	if len(raw) == 0 || len(sids) == 0 {
		return raw, nil
	}
	s, err := DecodeLifecycleState(raw)
	if err != nil {
		return nil, err
	}
	gone := make(map[int32]bool, len(sids))
	for _, sid := range sids {
		gone[sid] = true
		delete(s.Assets, sid)
		delete(s.AssetIdentities, sid)
	}
	var cohorts []PortfolioCohort
	for _, cohort := range s.Cohorts {
		kept := make([]CohortContribution, 0, len(cohort.Contributions))
		for _, x := range cohort.Contributions {
			if !gone[x.SID] {
				kept = append(kept, x)
			}
		}
		if len(kept) == 0 && len(cohort.Contributions) > 0 {
			continue
		}
		cohort.Contributions = kept
		cohorts = append(cohorts, cohort)
	}
	s.Cohorts = cohorts
	return json.Marshal(s)
}
func signed(value float64) int {
	if value > 0 {
		return 1
	}
	if value < 0 {
		return -1
	}
	return 0
}
func positionQuantity(e PositionEvidence) (float64, error) {
	if e.Quantity == "" {
		return 0, nil
	}
	return decimalFloat(e.Quantity)
}
func pendingQuantity(e PositionEvidence) (float64, error) {
	if e.PendingQuantity == "" {
		return 0, nil
	}
	return decimalFloat(e.PendingQuantity)
}
func allocationWeight(a Allocation, c PortfolioContext, sid int32) (float64, error) {
	v, err := decimalFloat(a.Value)
	if err != nil {
		return 0, err
	}
	if a.Basis == NAVFraction {
		return v, nil
	}
	mark := c.Marks[sid]
	if mark <= 0 && v != 0 {
		return 0, fmt.Errorf("factor: missing quantity valuation for SID %d", sid)
	}
	return v * mark / c.Spec.Budget.NAV, nil
}
func (p *LifecyclePolicy) holding(c PortfolioContext, sid int32) HoldingRule {
	h := p.config.Holding
	r := HoldingRule{
		MinBars:         h.MinBars,
		MaxBars:         h.MaxBars,
		MinDuration:     h.MinDuration,
		MaxDuration:     h.MaxDuration,
		StopLossPct:     h.StopLossPct,
		TrailingStopPct: h.TrailingStopPct,
	}
	if rule, ok := c.HoldingRules[sid]; ok {
		r = rule
	}
	if o, ok := h.ByAsset[c.AssetNames[sid]]; ok {
		if o.MinBars != nil {
			r.MinBars = *o.MinBars
			r.MinDuration = ""
		}
		if o.MaxBars != nil {
			r.MaxBars = *o.MaxBars
			r.MaxDuration = ""
		}
		if o.MinDuration != nil {
			r.MinDuration = *o.MinDuration
			r.MinBars = 0
		}
		if o.MaxDuration != nil {
			r.MaxDuration = *o.MaxDuration
			r.MaxBars = 0
		}
		if o.StopLossPct != nil {
			r.StopLossPct = *o.StopLossPct
		}
		if o.TrailingStopPct != nil {
			r.TrailingStopPct = *o.TrailingStopPct
		}
	}
	return r
}
func holdingMillis(bars int, duration string, bar int64) int64 {
	if duration != "" {
		d, _ := time.ParseDuration(duration)
		return d.Milliseconds()
	}
	return int64(bars) * bar
}

func cohortOwnsUnsettledSID(c PortfolioContext, s LifecycleState, sid int32) bool {
	for _, cohort := range s.Cohorts {
		for _, contribution := range cohort.Contributions {
			if contribution.SID == sid && (cohort.Expires > c.GridTime || contribution.Outstanding || mustQuantity(contribution.Filled) != 0) {
				return true
			}
		}
	}
	return false
}

// A missing SID in complete position evidence is settled flat. Forget its
// completed lifecycle only after every live data scope and batch releases it.
func pruneReleasedLifecycle(c PortfolioContext, s *LifecycleState) []int32 {
	scoped := map[int32]bool{}
	for sid := range c.AssetNames {
		scoped[sid] = true
	}
	for _, pool := range [][]int32{c.Universe.Investable, c.Universe.Reference, c.Universe.Tradable, c.Universe.Evaluation, c.Universe.Tracked} {
		for _, sid := range pool {
			scoped[sid] = true
		}
	}
	var removed []int32
	for _, sid := range mapSIDs(s.Assets) {
		a := s.Assets[sid]
		if a.Last.Value != "0" || c.GridTime < a.CooldownUntil || scoped[sid] || cohortOwnsUnsettledSID(c, *s, sid) {
			continue
		}
		e := c.Positions[sid]
		q, err := positionQuantity(e)
		if err != nil {
			continue
		}
		pending, err := pendingQuantity(e)
		if err != nil || q != 0 || pending != 0 || e.PendingUnknown || e.IncreasingPending {
			continue
		}
		delete(s.Assets, sid)
		delete(s.AssetIdentities, sid)
		removed = append(removed, sid)
	}
	return removed
}
func mustQuantity(value string) float64 {
	if value == "" {
		return 0
	}
	v, _ := decimalFloat(value)
	return v
}
func (p *LifecyclePolicy) finish(c PortfolioContext, s LifecycleState, target map[int32]Allocation, reasons []Diagnostic, emit bool, patchOverride ...bool) (PortfolioProposal, error) {
	for sid := range s.AssetIdentities {
		if _, active := s.Assets[sid]; !active {
			delete(s.AssetIdentities, sid)
		}
	}
	for sid := range s.Assets {
		if name := c.AssetNames[sid]; name != "" {
			s.AssetIdentities[sid] = name
		}
	}
	if len(s.Assets) > MaxPortfolioActiveAssets {
		return PortfolioProposal{}, errors.New("factor: active policy state limit exceeded")
	}
	s.Sequence = c.Spec.PlanSequence
	s.LedgerCursor = c.LedgerCursor
	if c.RiskOnly {
		s.LastRiskGrid = c.GridTime
	} else {
		s.LastGrid = c.GridTime
	}
	raw, err := json.Marshal(s)
	if err != nil {
		return PortfolioProposal{}, err
	}
	if len(raw) > MaxPortfolioStateBytes {
		return PortfolioProposal{}, errors.New("factor: policy checkpoint exceeds byte budget")
	}
	result := PortfolioProposal{NextState: raw, Reasons: slices.Clone(reasons), PlanSequence: c.Spec.PlanSequence, DecisionTime: c.Spec.DecisionTime, ExpireAt: c.Spec.ExpireAt}
	for _, reason := range reasons {
		if reason.Code == "exit-await-reconcile" {
			var sid int32
			if _, err := fmt.Sscanf(reason.Detail, "SID %d", &sid); err == nil {
				result.ReconcileSIDs = append(result.ReconcileSIDs, sid)
			}
		}
	}
	result.ReconcileSIDs = fcore.SortedSIDs(result.ReconcileSIDs)
	if emit {
		spec := c.Spec
		spec.Mode = Full
		usePatch := c.RiskOnly || (len(patchOverride) > 0 && patchOverride[0])
		if usePatch && p.config.Transition.Mode != "cohort" {
			spec.Mode = Patch
		}
		spec.Diagnostics = append(slices.Clone(spec.Diagnostics), reasons...)
		result.Target, err = NewPortfolioTarget(spec, target)
		if err != nil {
			return result, err
		}
	}
	result.AcceptanceID, err = fstore.ContentHash(struct {
		Spec  PortfolioSpec
		State json.RawMessage
	}{c.Spec, raw})
	return result, err
}

// normalizeContext defaults the grid/score fields and validates every visible holding and
// transition rule against the round's bar and the configured transition.
func (p *LifecyclePolicy) normalizeContext(c *PortfolioContext) error {
	if c.GridTime == 0 {
		c.GridTime = c.Frame.GridTime
	}
	if c.GridTime == 0 {
		c.GridTime = c.Spec.DecisionTime
	}
	if c.ScoreName == "" {
		c.ScoreName = "score"
	}
	if c.BarMillis <= 0 {
		return errors.New("factor: positive base bar required")
	}
	if !c.RiskOnly {
		PopulateContextRiskFromFrame(c, p.config.Allocation)
	}
	for _, rule := range c.HoldingRules {
		if err := validateHolding(rule); err != nil {
			return err
		}
	}
	for sid, rule := range c.TransitionRules {
		if rule.ExitSteps < 0 || rule.Ratio < 0 || rule.Ratio >= 1 {
			return fmt.Errorf("factor: invalid visible transition for SID %d", sid)
		}
	}
	for sid := range c.AssetNames {
		rule := p.holding(*c, sid)
		if err := validateHolding(rule); err != nil {
			return err
		}
		minimum := holdingMillis(rule.MinBars, rule.MinDuration, c.BarMillis)
		maximum := holdingMillis(rule.MaxBars, rule.MaxDuration, c.BarMillis)
		if maximum > 0 && minimum > maximum {
			return fmt.Errorf("factor: SID %d minimum holding exceeds maximum", sid)
		}
		if p.config.Transition.Mode == "cohort" && minimum > int64(p.config.Transition.PeriodBars)*c.BarMillis {
			return fmt.Errorf("factor: SID %d minimum holding conflicts with cohort period", sid)
		}
	}
	return nil
}

// openState decodes the checkpoint, binds it to the policy/account identity and records the
// previous allocations on c. A grid that was already accepted yields a duplicate-grid proposal.
func (p *LifecyclePolicy) openState(c *PortfolioContext, raw json.RawMessage) (LifecycleState, *PortfolioProposal, error) {
	s, err := DecodeLifecycleState(raw)
	if err != nil {
		return s, nil, err
	}
	c.previousAllocations = map[int32]Allocation{}
	for sid, a := range s.Assets {
		c.previousAllocations[sid] = a.Last
	}
	if s.Schema != 0 {
		if s.AccountID != c.Spec.AccountID || s.StrategyID != c.Spec.StrategyID || s.ConfigHash != p.hash || s.Policy != p.config.Policy || s.SIDMappingVersion != c.SIDMappingVersion {
			return s, nil, errors.New("factor: incompatible lifecycle checkpoint; explicit migration required")
		}
		if !c.RiskOnly && c.GridTime <= s.LastGrid || c.RiskOnly && c.GridTime <= s.LastRiskGrid && c.LedgerCursor <= s.LedgerCursor {
			id, err := fstore.ContentHash(struct {
				Spec  PortfolioSpec
				State json.RawMessage
			}{c.Spec, raw})
			return s, &PortfolioProposal{NextState: append(json.RawMessage(nil), raw...), Reasons: []Diagnostic{{"duplicate-grid", "accepted grid already processed"}}, AcceptanceID: id, PlanSequence: c.Spec.PlanSequence, DecisionTime: c.Spec.DecisionTime, ExpireAt: c.Spec.ExpireAt}, err
		}
		for sid, name := range s.AssetIdentities {
			if current := c.AssetNames[sid]; current != "" && name != "" && current != name {
				return s, nil, fmt.Errorf("factor: SID %d identity changed; migration required", sid)
			}
		}
	} else {
		s.Schema = 1
		s.AccountID = c.Spec.AccountID
		s.StrategyID = c.Spec.StrategyID
		s.Policy = p.config.Policy
		s.ConfigHash = p.hash
		s.SIDMappingVersion = c.SIDMappingVersion
	}
	return s, nil, nil
}

// syncLifecycle reconciles per-asset lifecycle state with the round's position evidence: it
// resolves the rebalance schedule, resets settled-flat assets, and adopts or refreshes held ones.
func (r *lifeRound) syncLifecycle() error {
	c, s, p := &r.c, &r.s, r.p
	for sid, name := range c.AssetNames {
		if _, active := s.Assets[sid]; active && name != "" {
			s.AssetIdentities[sid] = name
		}
	}
	pruneReleasedLifecycle(*c, s)
	due, schedule, err := RebalanceDue(p.config.Rebalance, c.GridTime, c.BarMillis, s.LastRound, s.HasRound)
	if err != nil {
		return err
	}
	if c.RebalanceDue != nil {
		due = *c.RebalanceDue
	}
	if c.RiskOnly {
		due = false
	}
	r.due, r.schedule = due, schedule
	if !c.RiskOnly && c.Ideal == nil && len(p.config.Selection.GroupQuota) > 0 {
		for _, point := range policyScores(c.Frame, c.Universe, c.ScoreName) {
			if _, ok := c.Groups[point.sid]; !ok {
				return fmt.Errorf("factor: grouped selection requires visible group for SID %d", point.sid)
			}
		}
	}
	for _, sid := range mapSIDs(s.Assets) {
		a := s.Assets[sid]
		if a == nil || a.Last.Value != "0" {
			continue
		}
		e := c.Positions[sid]
		q, errQ := positionQuantity(e)
		pending, errP := pendingQuantity(e)
		if errQ == nil && errP == nil && q == 0 && pending == 0 && !e.PendingUnknown && !e.IncreasingPending {
			a.FirstFillTime = 0
			a.EntryGrid = 0
			a.EntryPrice = 0
			a.PeakPrice = 0
			a.RealizedEntry = false
			a.Direction = 0
			a.Exiting = false
			a.ExitStep = 0
			a.Forced = false
			a.Paused = false
			a.AnchorQuantity = ""
			a.AnchorWeight = 0
		}
	}
	for _, sid := range mapSIDs(c.Positions) {
		if err := r.adoptPosition(sid); err != nil {
			return err
		}
	}
	return nil
}

// adoptPosition creates or refreshes the lifecycle record of one held SID from its evidence.
func (r *lifeRound) adoptPosition(sid int32) error {
	c, s, p := &r.c, &r.s, r.p
	e := c.Positions[sid]
	q, err := positionQuantity(e)
	if err != nil {
		return err
	}
	pending, err := pendingQuantity(e)
	if err != nil {
		return err
	}
	if q == 0 && pending == 0 && !e.PendingUnknown && !e.IncreasingPending {
		if a := s.Assets[sid]; a != nil && a.Last.Value == "0" && c.GridTime >= a.CooldownUntil && !cohortOwnsUnsettledSID(*c, *s, sid) {
			delete(s.Assets, sid)
		}
		return nil
	}
	a := s.Assets[sid]
	if a == nil {
		a = &AssetLifecycle{Direction: signed(q), Last: Allocation{AbsoluteQuantity, floatDecimal(q)}}
		s.Assets[sid] = a
	}
	if q != 0 && a.FirstFillTime == 0 {
		a.FirstFillTime = e.FirstFillTime
		if a.FirstFillTime == 0 {
			if p.config.Holding.Adopt == "adopt" {
				a.FirstFillTime = c.GridTime
			} else if h := p.holding(*c, sid); h.MinBars > 0 || h.MaxBars > 0 || h.MinDuration != "" || h.MaxDuration != "" {
				return fmt.Errorf("factor: existing SID %d lacks verified fill age", sid)
			}
		}
	}
	if a.Direction == 0 {
		a.Direction = signed(q)
	}
	if q == 0 {
		return nil
	}
	if e.EntryPrice != "" {
		if ep, epErr := decimalFloat(e.EntryPrice); epErr == nil && ep > 0 {
			if !a.RealizedEntry || a.EntryPrice <= 0 {
				a.EntryPrice = ep
				a.PeakPrice = ep
				a.RealizedEntry = true
			} else if math.Abs(ep-a.EntryPrice) > 1e-12 {
				a.EntryPrice = ep
				if a.Direction > 0 && ep > a.PeakPrice {
					a.PeakPrice = ep
				} else if a.Direction < 0 && (a.PeakPrice <= 0 || ep < a.PeakPrice) {
					a.PeakPrice = ep
				}
			}
		}
	} else if a.EntryPrice <= 0 {
		ref := c.BarClose[sid]
		if ref <= 0 {
			ref = c.Marks[sid]
		}
		if ref > 0 {
			a.EntryPrice = ref
			a.PeakPrice = ref
		}
	}
	return nil
}

// evaluateStops advances every held asset's extreme price, collects the stop rules that fired and
// the SIDs in cooldown or stopped (which the selector must not pick again).
func (r *lifeRound) evaluateStops() {
	c, s, p := &r.c, r.s, r.p
	r.investable = make(map[int32]bool, len(c.Universe.Investable))
	for _, sid := range c.Universe.Investable {
		r.investable[sid] = true
	}
	r.stopReasons = map[int32]Diagnostic{}
	r.cooldown = map[int32]bool{}
	for _, sid := range mapSIDs(s.Assets) {
		a := s.Assets[sid]
		if a == nil {
			continue
		}
		if c.GridTime < a.CooldownUntil {
			r.cooldown[sid] = true
		}
		q, _ := positionQuantity(c.Positions[sid])
		if code, detail := p.evaluateAssetStop(*c, sid, a, q, p.holding(*c, sid)); code != "" {
			r.stopReasons[sid] = Diagnostic{code, detail}
			r.cooldown[sid] = true
		}
	}
}

// recordTargets writes the emitted allocations back into the lifecycle records, opening a record
// (entry grid and reference price) for newly targeted SIDs.
func (r *lifeRound) recordTargets() {
	c, s := &r.c, r.s
	for sid, a := range r.targets {
		life := s.Assets[sid]
		val := mustQuantity(a.Value)
		newDir := signed(val)
		if life == nil {
			life = &AssetLifecycle{Direction: newDir}
			s.Assets[sid] = life
		}
		if newDir != 0 && (life.Direction == 0 || life.EntryPrice <= 0) {
			life.Direction = newDir
			life.EntryGrid = c.GridTime
			ref := c.BarClose[sid]
			if ref <= 0 {
				ref = c.Marks[sid]
			}
			if ref > 0 {
				life.EntryPrice = ref
				life.PeakPrice = ref
				life.RealizedEntry = false
			}
		}
		life.Last = a
	}
}
