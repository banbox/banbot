package orm

import (
	"context"
	"math"
	"sort"
	"time"

	"github.com/banbox/banbot/calendar"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/internal/lock"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// RollReasonVenue is the Reason of a switch taken from the venue's main contract (SyncRollTableFromVenue);
// RollReasonVenueNoClose tells that the two contracts have no common trading day, so the factor step is 1.
const (
	RollReasonVenue        = "venue"
	RollReasonVenueNoClose = "venue:no_common_close"
)

// RollSyncResult is the outcome of a roll table sync.
type RollSyncResult struct {
	Added     []AdjPoint    // points written, ascending
	Conflicts []AdjConflict // derived points at or before the newest stored point that disagree with the stored table; stored points are kept
	Contracts int           // contracts of the product in the catalog
	ThroughMS int64         // newest daily bar (trading-day start) of any contract, 0 without bars
	Switches  []RollSwitch  // the switches behind Added, with decision day, closes and reason
}

// rollReadBars reads the stored raw daily bars of a contract that start before endMS, ascending.
// StorageHooks.RollReadBars replaces it in tests without bar tables.
func rollReadBars(ctx context.Context, q *Queries, ins *Instrument, endMS int64) ([]RollBar, *errs.Error) {
	if hook := Attached[rollHooks](q.storage).ReadBars; hook != nil {
		return hook(ctx, q, ins, endMS)
	}
	fields := []string{klineClose, klineVolume}
	if ins.BarFamily().Has(FieldOpenInterest) {
		fields = append(fields, FieldOpenInterest)
	}
	// A contract is raw-stored and has no factor line of its own: the rows are never adjusted.
	rows, err := q.Read(ctx, ReadRequest{Ins: ins, TimeFrame: "1d", Fields: fields, StartMS: 1, EndMS: endMS, Limit: 0, WithUnfinished: false})
	if err != nil {
		return nil, err
	}
	bars := make([]RollBar, 0, len(rows))
	for _, row := range rows {
		if row == nil {
			continue
		}
		bar := RollBar{DayMS: row.TimeMS}
		bar.Close, _ = row.FloatValueDefault(klineClose)
		bar.Volume, _ = row.FloatValueDefault(klineVolume)
		bar.OI, _ = row.FloatValueDefault(FieldOpenInterest)
		bars = append(bars, bar)
	}
	return bars, nil
}

type rollInput struct {
	contracts []*Instrument
	data      []RollContract
	cal       *calendar.Calendar
	throughMS int64
}

func (q *Queries) rollCheck(cont *Instrument) *errs.Error {
	if cont == nil || cont.ID <= 0 {
		return errs.NewMsg(errs.CodeParamRequired, "roll table: a stored continuous instrument is required")
	}
	if !cont.Combined || cont.Kind != KindFuture || cont.Product == "" {
		return errs.NewMsg(core.ErrBadConfig, "roll table: %s is not a continuous futures instrument (combined, future, with a product)", cont.Symbol)
	}
	if q == nil || q.symbols == nil {
		return errs.NewMsg(core.ErrBadConfig, "roll table: a catalog is required to list the contracts")
	}
	return nil
}

func (q *Queries) rollLoad(ctx context.Context, cont *Instrument) (*rollInput, *errs.Error) {
	in := &rollInput{contracts: q.catalogState().ContractsOf(cont)}
	endMS := syncNowMS(q, 0)
	if endMS <= 0 {
		endMS = time.Now().UnixMilli()
	}
	for _, ins := range in.contracts {
		bars, err := rollReadBars(ctx, q, ins, endMS)
		if err != nil {
			return nil, err
		}
		for _, b := range bars {
			in.throughMS = max(in.throughMS, b.DayMS)
		}
		in.data = append(in.data, RollContract{Ins: ins, Bars: bars})
	}
	// The continuous instrument's own calendar, else the first session calendar of a contract.
	in.cal = q.calendarOf(cont)
	if in.cal.Full() {
		for _, ins := range in.contracts {
			if cal := q.calendarOf(ins); !cal.Full() {
				in.cal = cal
				break
			}
		}
	}
	return in, nil
}

// SyncRollTable derives the roll table of cont from the stored daily bars of its contracts (rule, see DeriveRolls)
// and extends the stored table. Stored points are never rewritten: a derived point at or before the newest stored
// point that differs (another contract or a factor beyond AdjConflictTolerance) is reported in Conflicts, and
// derived points after the newest stored point are written with their factors rebased on the stored point. A second
// run writes nothing. QuestDB: AddAdjFactors returns after the written points are readable.
func (q *Queries) SyncRollTable(ctx context.Context, cont *Instrument, rule RollRule) (*RollSyncResult, *errs.Error) {
	if err := q.rollCheck(cont); err != nil {
		return nil, err
	}
	rule, err_ := rule.normalized()
	if err_ != nil {
		return nil, errs.New(core.ErrBadConfig, err_)
	}
	if rule.Kind == RollKindVenue {
		return nil, errs.NewMsg(errs.CodeNotSupport, "roll table: kind %q is synced with SyncRollTableFromVenue", rule.Kind)
	}
	in, err := q.rollLoad(ctx, cont)
	if err != nil {
		return nil, err
	}
	switches, err_ := DeriveRolls(in.cal, in.data, rule)
	if err_ != nil {
		return nil, errs.New(core.ErrBadConfig, err_)
	}
	res := &RollSyncResult{Contracts: len(in.contracts), ThroughMS: in.throughMS}
	derived := RollPoints(switches, nil)
	stored, err := q.rollStored(ctx, cont)
	if err != nil {
		return nil, err
	}
	var lastStored *AdjPoint
	if n := len(stored); n > 0 {
		lastStored = &stored[n-1]
	}
	// The derived table against the stored one, up to the newest stored point.
	byStart := make(map[int64][]AdjPoint)
	for _, p := range stored {
		byStart[p.StartMS] = append(byStart[p.StartMS], p)
	}
	lastDerived := int64(math.MinInt64)
	if n := len(derived); n > 0 {
		lastDerived = derived[n-1].StartMS
	}
	tol := q.storage.adjConflictTolerance()
	cut := 0 // derived points before cut are at or before the newest stored point
	if lastStored != nil {
		cut = sort.Search(len(derived), func(i int) bool { return derived[i].StartMS > lastStored.StartMS })
		for _, p := range derived[:cut] {
			if !hasRollPoint(byStart[p.StartMS], p, tol) {
				stor := AdjPoint{StartMS: p.StartMS}
				if got := byStart[p.StartMS]; len(got) > 0 {
					stor = got[len(got)-1]
				}
				res.Conflicts = append(res.Conflicts, AdjConflict{StartMS: p.StartMS, Stored: stor, Got: p})
			}
		}
		for _, p := range stored {
			if p.StartMS <= lastDerived && !hasRollPoint(derivedAt(derived, p.StartMS), p, tol) && !conflictAt(res.Conflicts, p.StartMS) {
				res.Conflicts = append(res.Conflicts, AdjConflict{StartMS: p.StartMS, Stored: p, Got: AdjPoint{StartMS: p.StartMS}})
			}
		}
	}
	newSwitches := switches[cut:]
	if len(newSwitches) > 0 {
		points := derived[cut:]
		if lastStored != nil {
			// The new factors continue the stored table, which may differ from the derived one.
			points = RollPoints(newSwitches, lastStored)
			if first := newSwitches[0]; first.From == nil || first.From.ID != lastStored.SubID {
				res.Conflicts = append(res.Conflicts, AdjConflict{StartMS: points[0].StartMS, Stored: *lastStored, Got: points[0]})
				points = nil
			}
		}
		if err := q.rollWrite(ctx, cont, points); err != nil {
			return res, err
		}
		if len(points) > 0 {
			res.Added, res.Switches = points, newSwitches
		}
	}
	rollLogConflicts(cont, res)
	return res, nil
}

func derivedAt(derived []AdjPoint, startMS int64) []AdjPoint {
	i := sort.Search(len(derived), func(i int) bool { return derived[i].StartMS >= startMS })
	if i < len(derived) && derived[i].StartMS == startMS {
		return derived[i : i+1]
	}
	return nil
}

func conflictAt(list []AdjConflict, startMS int64) bool {
	for _, c := range list {
		if c.StartMS == startMS {
			return true
		}
	}
	return false
}

// hasRollPoint reports whether one of cands is the same period as p: the same contract and the same factor.
func hasRollPoint(cands []AdjPoint, p AdjPoint, tol float64) bool {
	for _, c := range cands {
		if c.SubID == p.SubID && sameFactorValue(c.factor(), p.factor(), tol) {
			return true
		}
	}
	return false
}

func rollLogConflicts(cont *Instrument, res *RollSyncResult) {
	for _, c := range res.Conflicts {
		log.Warn("stored roll point disagrees with the derivation, kept", zap.String("symbol", cont.Symbol),
			zap.Int32("sid", cont.ID), zap.Int64("start_ms", c.StartMS), zap.Int32("stored_sub", c.Stored.SubID),
			zap.Int32("got_sub", c.Got.SubID), zap.Float64("stored_factor", c.Stored.factor()), zap.Float64("got_factor", c.Got.factor()))
	}
}

// rollStored reads the stored table of cont, ascending by time.
func (q *Queries) rollStored(ctx context.Context, cont *Instrument) ([]AdjPoint, *errs.Error) {
	rows, err := q.GetAdjFactors(ctx, cont.ID)
	if err != nil {
		return nil, NewDbErr(core.ErrDbReadFail, err)
	}
	out := make([]AdjPoint, 0, len(rows))
	for _, row := range rows {
		out = append(out, AdjPoint{StartMS: row.StartMs, Factor: row.Factor, Share: normShare(row.Share), SubID: row.SubID})
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].StartMS < out[j].StartMS })
	return out, nil
}

func (q *Queries) rollWrite(ctx context.Context, cont *Instrument, points []AdjPoint) *errs.Error {
	if len(points) == 0 {
		return nil
	}
	args := make([]AddAdjFactorsParams, 0, len(points))
	for _, p := range points {
		args = append(args, AddAdjFactorsParams{Sid: cont.ID, SubID: p.SubID, StartMs: p.StartMS, Factor: p.factor(), Share: 1})
	}
	if _, err := q.AddAdjFactors(ctx, args); err != nil {
		return NewDbErr(core.ErrDbExecFail, err)
	}
	return nil
}

// SyncRollTableFromVenue extends the roll table of cont with the main contract the venue names. A venue only
// knows its current main contract, not its history: an empty table is first derived from the local bars with the
// lead rule (when there are any). When the main contract differs from the contract of the newest stored point, a
// point is appended at the first session of the trading day after the newest stored bar day of the product; its
// factor comes from the closes of both contracts on the last day both have data (step 1 when there is none, see
// RollReasonVenueNoClose). Nothing is written while the venue's contract is the stored one or the new point would
// not be later than the newest stored point.
func (q *Queries) SyncRollTableFromVenue(ctx context.Context, cont *Instrument, fetcher banexg.ContractChainFetcher, params map[string]interface{}) (*RollSyncResult, *errs.Error) {
	if err := q.rollCheck(cont); err != nil {
		return nil, err
	}
	if fetcher == nil {
		return nil, errs.NewMsg(errs.CodeParamRequired, "roll table: a contract chain fetcher is required")
	}
	in, err := q.rollLoad(ctx, cont)
	if err != nil {
		return nil, err
	}
	res := &RollSyncResult{Contracts: len(in.contracts), ThroughMS: in.throughMS}
	stored, err := q.rollStored(ctx, cont)
	if err != nil {
		return nil, err
	}
	if len(stored) == 0 {
		if in.throughMS == 0 {
			return res, nil
		}
		first, err := q.SyncRollTable(ctx, cont, RollRule{})
		if err != nil {
			return first, err
		}
		res.Added, res.Conflicts, res.Switches = first.Added, first.Conflicts, first.Switches
		stored = append(stored, first.Added...)
		if len(stored) == 0 {
			return res, nil
		}
	}
	last := stored[len(stored)-1]
	market, ferr := fetcher.FetchMainContract(cont.Product, params)
	if ferr != nil {
		return res, ferr
	}
	if market == nil {
		return res, errs.NewMsg(core.ErrInvalidSymbol, "roll table: the venue returned no main contract for %s", cont.Product)
	}
	var main *Instrument
	for _, ins := range in.contracts {
		if ins.Symbol == market.Symbol {
			main = ins
			break
		}
	}
	if main == nil {
		return res, errs.NewMsg(core.ErrInvalidSymbol, "roll table: main contract %s of %s is not in the instrument catalog", market.Symbol, cont.Product)
	}
	if last.SubID == main.ID || in.throughMS == 0 {
		return res, nil
	}
	rc := newRollCalendar(in.cal)
	throughDate, ok := rc.dateOf(in.throughMS)
	if !ok {
		return res, nil
	}
	effMS, ok := rc.nextOpen(throughDate)
	if !ok || effMS <= last.StartMS {
		return res, nil
	}
	sw := RollSwitch{DecisionMS: in.throughMS, EffectMS: effMS, To: main, Reason: RollReasonVenueNoClose}
	var held *Instrument
	for _, ins := range in.contracts {
		if ins.ID == last.SubID {
			held = ins
			break
		}
	}
	if held != nil {
		sw.From = held
		sw.FromClose, sw.ToClose = commonRollClose(in, held, main)
		if sw.FromClose > 0 && sw.ToClose > 0 {
			sw.Reason = RollReasonVenue
		}
	} else if last.SubID == 0 {
		sw.Reason = RollReasonVenue
	}
	points := RollPoints([]RollSwitch{sw}, &last)
	if err := q.rollWrite(ctx, cont, points); err != nil {
		return res, err
	}
	res.Added = append(res.Added, points...)
	res.Switches = append(res.Switches, sw)
	return res, nil
}

// commonRollClose returns the closes of a and b on the newest trading day both have a bar, 0, 0 when there is none.
func commonRollClose(in *rollInput, a, b *Instrument) (closeA, closeB float64) {
	barsOf := func(ins *Instrument) map[int64]float64 {
		for _, c := range in.data {
			if c.Ins.ID == ins.ID {
				m := make(map[int64]float64, len(c.Bars))
				for _, bar := range c.Bars {
					if bar.Close > 0 {
						m[bar.DayMS] = bar.Close
					}
				}
				return m
			}
		}
		return nil
	}
	ma, mb := barsOf(a), barsOf(b)
	var best int64 = -1
	for day := range ma {
		if _, ok := mb[day]; ok && day > best {
			best = day
		}
	}
	if best < 0 {
		return 0, 0
	}
	return ma[best], mb[best]
}

// MappedContract returns the contract of a continuous instrument in effect at atMS (from its cached factor line,
// resolved through the catalog when the line holds only the sid). atMS before the first point gives nil, false. An
// ordinary instrument maps to itself; a point without a contract (sub_id 0) maps to cont.
func (q *Queries) MappedContract(ctx context.Context, cont *Instrument, atMS int64) (*Instrument, bool) {
	if cont == nil {
		return nil, false
	}
	if !cont.Combined {
		return cont, true
	}
	line, err := q.GetFactorLine(ctx, cont.ID)
	if err != nil || line.Empty() {
		return nil, false
	}
	i := line.index(atMS)
	if i < 0 {
		return nil, false
	}
	p := line.Points[i]
	if p.SubID == 0 {
		return cont, true
	}
	if p.Ins != nil {
		return p.Ins, true
	}
	if q != nil && q.symbols != nil {
		if ins := q.symbols.BySID(p.SubID); ins != nil {
			return ins, true
		}
	}
	return nil, false
}

// syncRollsAfterDownload keeps the roll tables of continuous futures instruments current: ins is either such an
// instrument or a dated contract whose new bars can extend the tables of its product's continuous instruments.
// Only an empty or continuous line is synced (a Combined instrument with a corporate-action line is left alone), with
// the rule of Catalog.SetRollRules; kind venue needs a fetcher: only an empty table is seeded here (lead rule), the
// venue's main contract is followed by the live sync (data/live_roll_sync.go). Best effort and throttled like
// syncAdjustmentsAfterDownload: a failure is logged and retried by a later download.
func syncRollsAfterDownload(ctx context.Context, sess *Queries, ins *Instrument, nowMS int64) {
	if ins == nil || ins.Kind != KindFuture || sess == nil || sess.symbols == nil {
		return
	}
	if sess.klineRuntimeOptions().Live {
		// A live run syncs after the close of a trading day, once the daily bars of every contract are in
		// (data/live_roll_sync.go): a table written when only some contracts have the newest day could take the
		// factor from an earlier common close and would never be rewritten.
		return
	}
	conts := []*Instrument{ins}
	if !ins.Combined {
		conts = sess.catalogState().continuousOf(ins)
	}
	for _, cont := range conts {
		if last, ok := Attached[rollSeen](sess.storage).Last(cont.ID); ok && nowMS-last < adjSyncEveryMS && nowMS >= last {
			continue
		}
		line, err := sess.GetFactorLine(ctx, cont.ID)
		if err != nil || !(line.Empty() || line.Continuous()) {
			continue
		}
		rule := sess.catalogState().RollRuleOf(cont)
		if kind, _ := ParseRollKind(rule.Kind); kind == RollKindVenue {
			// the venue knows only its current main contract: offline, an empty table is seeded from the local
			// bars with the lead rule (what SyncRollTableFromVenue does first); later points come from the live sync
			if !line.Empty() {
				continue
			}
			rule = RollRule{}
		}
		Attached[rollSeen](sess.storage).Mark(cont.ID, nowMS)
		res, err := sess.SyncRollTable(ctx, cont, rule)
		if err != nil {
			Attached[rollSeen](sess.storage).Forget(cont.ID)
			log.Warn("sync roll table fail", zap.String("symbol", cont.Symbol), zap.Int32("sid", cont.ID), zap.String("err", err.Short()))
			continue
		}
		if len(res.Added) > 0 {
			log.Info("roll table extended", zap.String("symbol", cont.Symbol), zap.Int32("sid", cont.ID), zap.Int("added", len(res.Added)))
		}
	}
}

// rollSeen is the ms of the last roll sync attempt per continuous instrument.
type rollSeen struct{ lock.LastSeen[int32] }
