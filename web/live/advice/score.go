package advice

import (
	"cmp"
	"context"
	"math"
	"slices"
	"strconv"
	"strings"

	llm "github.com/banbox/banbot/llm/advice"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/web/live/common"
)

const (
	// minSamples is the smallest sample that gets rates; below it only counts are reported.
	minSamples = 30
	// maxScored bounds the records one score reads, newest first.
	maxScored = 5000
	// maxOutcomes bounds the entries gated by postures that one score reads, newest first.
	maxOutcomes = 20000
)

const scoreNote = "Descriptive figures of recorded decisions linked to closed orders; open positions are not counted. " +
	"The profit difference is the main figure: what the restrictions changed. A hit is a restricted entry whose order lost, a miss one whose order did not; " +
	"entries left alone are counted as unchanged and not judged. Entries under one posture are not independent of each other. " +
	"if_enforced is hypothetical: what shadow decisions would have changed had they been applied, ignoring every knock-on effect. " +
	"Neither is evidence of a benefit. Reviews of single orders are never applied, so their figures are all hypothetical: " +
	"a veto or a smaller entry is taken from the realised result of the order, a reduction or exit of a position from the price when the review " +
	"was answered against the average exit price, without fees; a tighter stop is only counted. Repeated reviews of a position count once, " +
	"the first that would have acted."

type scoreIn struct {
	Kind   string `json:"kind,omitempty" query:"kind" validate:"omitempty,oneof=posture entry_review exit_review entry_proposal"`
	FromMS int64  `json:"from_ms,omitempty" query:"from_ms" validate:"gte=0"`
	ToMS   int64  `json:"to_ms,omitempty" query:"to_ms" validate:"gte=0"`
}

func (in *scoreIn) Validate() error { return common.LiveRange(in.FromMS, in.ToMS) }

type scoreOut struct {
	Enabled          bool         `json:"enabled"`
	ShareAccountData bool         `json:"share_account_data"`
	MinSamples       int          `json:"min_samples"`
	Decisions        int          `json:"decisions" jsonschema:"ok decisions read"`
	Truncated        bool         `json:"truncated" jsonschema:"only the newest decisions or entries of the range were read; narrow it"`
	Groups           []scoreGroup `json:"groups"`
	Note             string       `json:"note,omitempty"`
}

type scoreGroup struct {
	Model         string `json:"model"`
	PromptID      string `json:"prompt_id" jsonschema:"empty for pushed postures"`
	PromptVersion string `json:"prompt_version"`
	Decisions     int    `json:"decisions"`
	NoOrder       int    `json:"no_order" jsonschema:"decisions linked to no order; a posture that decided no entry"`
	Pruned        int    `json:"pruned" jsonschema:"postures older than ai_advice.outcome_days: what they did to entries is no longer known"`
	// Entries, Blocked and Unlinked count the entries postures decided, one decision may have many.
	Entries   int `json:"entries" jsonschema:"entries decided by postures; for reviews, reviewed entries or positions"`
	Blocked   int `json:"blocked" jsonschema:"entries an applied posture refused; no order exists to judge them by"`
	Unlinked  int `json:"unlinked" jsonschema:"entries let through without a known order: refused later, sent again after an error, or the link was not recorded"`
	NotClosed int `json:"not_closed" jsonschema:"linked order is still open; excluded"`
	// RefusedAfterGate orders were sent and never opened; a fault that lost the order history shows here, too.
	RefusedAfterGate int `json:"refused_after_gate" jsonschema:"linked order is neither open nor in the history: refused after the posture let it through; excluded"`
	Unscored         int `json:"unscored" jsonschema:"closed, but of a kind or with a result that cannot be judged"`
	// Followed are applied decisions, judged by the closed order they let through.
	Followed followed `json:"followed"`
	// IfEnforced are shadow decisions, which were never applied.
	IfEnforced ifEnforced `json:"if_enforced"`
	// Review is what only reviews of single orders have; their other hypothetical figures are in IfEnforced.
	Review *reviewScore `json:"review,omitempty"`
}

type reviewScore struct {
	Hypothetical bool `json:"hypothetical"`
	BeforeFill   int  `json:"before_fill" jsonschema:"entry reviews of closed orders answered before the order filled"`
	AfterFill    int  `json:"after_fill" jsonschema:"entry reviews of closed orders answered only after the fill"`
	WouldTighten int  `json:"would_tighten" jsonschema:"suggested a closer stop; counted only"`
	WouldReduce  int  `json:"would_reduce" jsonschema:"positions a review would have reduced"`
	WouldExit    int  `json:"would_exit" jsonschema:"positions a review would have closed"`
	Repeated     int  `json:"repeated" jsonschema:"further reviews of a position, which are not counted"`
}

// rates are taken from the judged samples and present from minSamples of them on.
type rates struct {
	HitRate *float64 `json:"hit_rate,omitempty"`
	Brier   *float64 `json:"brier,omitempty"`
	Buckets []bucket `json:"buckets,omitempty"`
}

type bucket struct {
	Low            float64 `json:"low"`
	High           float64 `json:"high"`
	Count          int     `json:"count"`
	Hits           int     `json:"hits"`
	MeanConfidence float64 `json:"mean_confidence"`
	HitRate        float64 `json:"hit_rate"`
}

type followed struct {
	Samples int `json:"samples"`
	// MeanProfitRateDiff is the mean of (scale-1) times the profit rate of the closed order: the change of profit per cost
	// of the order at full size.
	MeanProfitRateDiff *float64 `json:"mean_profit_rate_diff,omitempty" jsonschema:"what reducing entries changed; negative = it cost money"`
	ProfitDiff         *float64 `json:"profit_diff,omitempty" jsonschema:"sum of (1-1/scale) times profit; only with ai_advice.share_account_data"`
	Unchanged          int      `json:"unchanged" jsonschema:"entries let through at full size, not judged"`
	Judged             int      `json:"judged" jsonschema:"entries made smaller: a hit when the order lost"`
	Wins               int      `json:"wins" jsonschema:"closed orders with a positive result"`
	rates
	MeanProfitRate *float64 `json:"mean_profit_rate,omitempty"`
	ProfitSum      *float64 `json:"profit_sum,omitempty" jsonschema:"only with ai_advice.share_account_data"`
}

type ifEnforced struct {
	Hypothetical bool `json:"hypothetical"`
	Samples      int  `json:"samples"`
	// MeanProfitRateDiff is the mean of (scale-1) times the profit rate of the closed order.
	MeanProfitRateDiff *float64 `json:"mean_profit_rate_diff,omitempty" jsonschema:"what the decisions would have changed; negative = they would have cost money"`
	ProfitDiff         *float64 `json:"profit_diff,omitempty" jsonschema:"sum of (scale-1) times profit; only with ai_advice.share_account_data"`
	WouldBlock         int      `json:"would_block"`
	WouldScale         int      `json:"would_scale"`
	Unchanged          int      `json:"unchanged" jsonschema:"entries that would have kept their size, not judged"`
	Judged             int      `json:"judged" jsonschema:"entries that would have been blocked or made smaller: a hit when the order lost"`
	rates
}

// tally collects the samples of one section of a group: orders a decision allowed at a scale. Without the decision an
// order would have had its full size.
type tally struct {
	samples                          int
	judged                           []llm.Scored // the restricted ones
	rate, amount, rateDiff, sizeDiff float64
}

// add takes a closed order. sizeDiff is what the decision changed or would have changed of its profit. A decision that
// restricted the order was right when the order lost, so its profit counts the other way round; one that left the order
// alone says nothing that could be right or wrong.
func (t *tally) add(scale, confidence float64, od *ormo.InOutOrder, sizeDiff float64) {
	t.addDiff(scale, confidence, od, (scale-1)*od.ProfitRate, sizeDiff)
}

// addDiff is add with the change of the profit rate given, for a decision that does not work through the size.
func (t *tally) addDiff(scale, confidence float64, od *ormo.InOutOrder, rateDiff, sizeDiff float64) {
	t.samples++
	t.rate += od.ProfitRate
	t.amount += od.Profit
	t.rateDiff += rateDiff
	t.sizeDiff += sizeDiff
	if scale < 1 {
		t.judged = append(t.judged, llm.Scored{Confidence: confidence, PnL: -od.Profit})
	}
}

func (t *tally) rates() rates {
	report := llm.Score(t.judged)
	if report.Samples < minSamples {
		return rates{}
	}
	r := rates{HitRate: &report.HitRate, Brier: &report.Brier}
	for _, b := range report.Buckets {
		r.Buckets = append(r.Buckets, bucket(b))
	}
	return r
}

// mean returns the mean of a sum over the samples and a total as the reply shows them, nil below minSamples.
func (t *tally) mean(sum, total float64, share bool) (mean, amount *float64) {
	if t.samples < minSamples {
		return nil, nil
	}
	sum /= float64(t.samples)
	if share {
		amount = &total
	}
	return &sum, amount
}

type groupKey struct{ model, promptID, promptVersion string }

func finite(v float64) bool { return !math.IsNaN(v) && !math.IsInf(v, 0) }

// scaleOf is the fraction of the size a decision allowed an order of a side, and false when the kind of the
// decision sizes no entry.
func scaleOf(r llm.Record, side string) (float64, bool) {
	var scale float64
	switch r.Kind {
	case llm.KindPosture:
		scale, _ = r.Verdict.Scale(side)
	case llm.KindEntry:
		scale, _ = r.Verdict.EntryScale()
	default:
		return 0, false
	}
	return scale, true
}

// links leads from decisions to orders.
type links struct {
	closed    map[string]*ormo.InOutOrder // see closedOrders
	open      map[string]bool             // by ID
	keptSince int64                       // what older postures did may have been deleted
}

// scoring collects the samples of the groups.
type scoring struct {
	links
	groups       map[groupKey]*scoreGroup
	follow, hypo map[groupKey]*tally
}

func (s *scoring) group(r llm.Record) (groupKey, *scoreGroup) {
	key := groupKey{r.Model, r.PromptID, r.PromptVersion}
	g := s.groups[key]
	if g == nil {
		g = &scoreGroup{Model: key.model, PromptID: key.promptID, PromptVersion: key.promptVersion}
		g.IfEnforced.Hypothetical = true
		if r.Kind == llm.KindEntry || r.Kind == llm.KindExit {
			g.Review = &reviewScore{Hypothetical: true}
		}
		s.groups[key], s.follow[key], s.hypo[key] = g, &tally{}, &tally{}
	}
	return key, g
}

// order judges one order by the fraction of its size a decision allowed; scaleOf gives it from the side of the order,
// and false when the decision sizes no entry.
func (s *scoring) order(r llm.Record, od *ormo.InOutOrder, shadow bool, scaleOf func(side string) (float64, bool)) {
	key, g := s.group(r)
	if od == nil {
		g.NotClosed++
		return
	}
	scale, sized := scaleOf(llm.SideOf(od.Short))
	// an applied decision that let the order through left some of its size
	if !sized || !shadow && scale <= 0 || !finite(od.Profit) || !finite(od.ProfitRate) {
		g.Unscored++
		return
	}
	confidence := answerOf(r).Confidence
	if !shadow {
		s.follow[key].add(scale, confidence, od, (1-1/scale)*od.Profit)
		if od.Profit > 0 {
			g.Followed.Wins++
		}
		if scale == 1 {
			g.Followed.Unchanged++
		}
		return
	}
	e := &g.IfEnforced
	switch {
	case scale == 0:
		e.WouldBlock++
	case scale < 1:
		e.WouldScale++
	default:
		e.Unchanged++
	}
	s.hypo[key].add(scale, confidence, od, (scale-1)*od.Profit)
}

// historyRef is the key closedOrders files an order under.
func historyRef(o llm.OrderRef) string { return cmp.Or(o.HistoryKey, o.ID) }

// entry counts the entries of an outcome and judges one that became an order by it.
func (s *scoring) entry(r llm.Record, o llm.Outcome) {
	_, g := s.group(r)
	n := int(max(o.Count, 1))
	g.Entries += n
	switch {
	case !o.Hypothetical && o.Act == llm.EffectBlocked:
		g.Blocked += n
	case o.OrderRef == (llm.OrderRef{}):
		g.Unlinked++
	case s.closed[historyRef(o.OrderRef)] == nil && !s.open[o.OrderRef.ID]:
		g.RefusedAfterGate++
	default:
		s.order(r, s.closed[historyRef(o.OrderRef)], o.Hypothetical, func(string) (float64, bool) { return o.Ratio, true })
	}
}

// entryReview judges the review of one entry through its own row, like an entry a shadow posture decided.
func (s *scoring) entryReview(r llm.Record, o llm.Outcome) {
	_, g := s.group(r)
	s.entry(r, o)
	od := s.closed[historyRef(o.OrderRef)]
	if o.OrderRef == (llm.OrderRef{}) || od == nil {
		return
	}
	if od.RealEnterMS() >= o.AtMS {
		g.Review.BeforeFill++
	} else {
		g.Review.AfterFill++
	}
	if o.Act == llm.EffectStopMoved {
		g.Review.WouldTighten++
	}
}

// reviewedLot is the review of a position that counts: the first that would have acted, else the first.
type reviewedLot struct {
	record llm.Record
	row    llm.Outcome
	all    int
}

type lotKey struct {
	group groupKey
	order string
}

func (s *scoring) keepFirst(lots map[lotKey]*reviewedLot, r llm.Record, o llm.Outcome) {
	key, _ := s.group(r)
	k := lotKey{key, historyRef(o.OrderRef)}
	lot := lots[k]
	if lot == nil {
		lots[k] = &reviewedLot{r, o, 1}
		return
	}
	lot.all++
	acts, kept := o.Act != llm.EffectPassed, lot.row.Act != llm.EffectPassed
	if acts && !kept || acts == kept && (o.AtMS < lot.row.AtMS || o.AtMS == lot.row.AtMS && o.ID < lot.row.ID) {
		lot.record, lot.row = r, o
	}
}

// position judges what the review of a position would have done. A reduction or exit is taken at the price of the
// time of the answer against the average exit of the order; the path a tighter stop would have met is not simulated.
func (s *scoring) position(lot *reviewedLot) {
	r, o := lot.record, lot.row
	key, g := s.group(r)
	g.Review.Repeated += lot.all - 1
	g.Entries++
	od := s.closed[historyRef(o.OrderRef)]
	switch {
	case o.OrderRef == (llm.OrderRef{}):
		g.Unlinked++
		return
	case od == nil && s.open[o.OrderRef.ID]:
		g.NotClosed++
		return
	case od == nil:
		g.RefusedAfterGate++
		return
	}
	confidence := answerOf(r).Confidence
	// an order that had closed when the answer came is one nothing could be done about
	usable := finite(od.Profit) && finite(od.ProfitRate) && od.ExitAt > o.AtMS
	switch o.Act {
	case llm.EffectStopMoved:
		g.Review.WouldTighten++
		return
	case llm.EffectPassed:
		if usable {
			g.IfEnforced.Unchanged++
			s.hypo[key].add(1, confidence, od, 0)
			return
		}
	case llm.EffectReduced, llm.EffectExited:
		if o.Act == llm.EffectExited {
			g.Review.WouldExit++
		} else {
			g.Review.WouldReduce++
		}
		// an average exit that includes a part closed before the review would be no comparison
		if usable && o.Held > 1-1e-9 && o.Quote > 0 && od.Enter != nil && od.Enter.Average > 0 && od.Exit != nil && od.Exit.Average > 0 {
			dir := 1.0
			if od.Short {
				dir = -1
			}
			diff := o.Ratio * dir * (o.Quote - od.Exit.Average) / od.Enter.Average
			s.hypo[key].addDiff(1-o.Ratio, confidence, od, diff, 0)
			return
		}
	}
	g.Unscored++
}

// scoreRecords links ok records to closed orders and groups them by model and prompt: a posture through the entries it
// decided (outcomes), any other decision through its own order.
func scoreRecords(records []llm.Record, outcomes []llm.Outcome, to links, share bool) []scoreGroup {
	s := &scoring{links: to, groups: map[groupKey]*scoreGroup{}, follow: map[groupKey]*tally{}, hypo: map[groupKey]*tally{}}
	byRecord := map[string][]llm.Outcome{}
	for _, o := range outcomes {
		byRecord[o.RecordID] = append(byRecord[o.RecordID], o)
	}
	lots := map[lotKey]*reviewedLot{}
	for _, r := range records {
		if r.Status != llm.StatusOK {
			continue
		}
		_, g := s.group(r)
		g.Decisions++
		entries := byRecord[r.ID]
		for _, o := range entries {
			switch r.Kind {
			case llm.KindEntry:
				s.entryReview(r, o)
			case llm.KindExit:
				s.keepFirst(lots, r, o)
			default:
				s.entry(r, o)
			}
		}
		review := r.Kind == llm.KindEntry || r.Kind == llm.KindExit
		switch {
		case len(entries) > 0:
		case r.OrderID == "" && (r.Kind == llm.KindPosture || review) && r.ExpiresAtMS < to.keptSince:
			g.Pruned++
		case r.OrderID == "":
			g.NoOrder++
		default:
			s.order(r, s.closed[r.OrderID], r.Mode == llm.ModeShadow, func(side string) (float64, bool) { return scaleOf(r, side) })
		}
	}
	for _, lot := range lots {
		s.position(lot)
	}
	return s.report(share)
}

// report finishes the groups in a stable order.
func (s *scoring) report(share bool) []scoreGroup {
	out := make([]scoreGroup, 0, len(s.groups))
	for key, g := range s.groups {
		f, h := s.follow[key], s.hypo[key]
		g.Followed.Samples, g.Followed.Judged, g.Followed.rates = f.samples, len(f.judged), f.rates()
		g.Followed.MeanProfitRate, g.Followed.ProfitSum = f.mean(f.rate, f.amount, share)
		g.Followed.MeanProfitRateDiff, g.Followed.ProfitDiff = f.mean(f.rateDiff, f.sizeDiff, share)
		g.IfEnforced.Samples, g.IfEnforced.Judged, g.IfEnforced.rates = h.samples, len(h.judged), h.rates()
		g.IfEnforced.MeanProfitRateDiff, g.IfEnforced.ProfitDiff = h.mean(h.rateDiff, h.sizeDiff, share)
		if g.PromptID == string(llm.KindExit) { // an exit has no size to take an amount from
			g.IfEnforced.ProfitDiff = nil
		}
		out = append(out, *g)
	}
	slices.SortFunc(out, func(a, b scoreGroup) int {
		return strings.Compare(a.Model+"\x00"+a.PromptID+"\x00"+a.PromptVersion, b.Model+"\x00"+b.PromptID+"\x00"+b.PromptVersion)
	})
	return out
}

// closedOrders are the closed orders of the account that exited at or after sinceMS, by the ID of their row and by their history key.
// A key belongs to one entry and is written by the engine; should its order have closed twice, the last close counts.
func (a *API) closedOrders(ctx context.Context, account string, sinceMS int64) (map[string]*ormo.InOutOrder, error) {
	task := a.core.TaskID(account)
	if task <= 0 { // no history of its own; task 0 would read every account
		return nil, nil
	}
	sess, conn, err := a.core.OrderReadConn(ctx)
	if err != nil {
		return nil, unavailable("the order history cannot be read")
	}
	defer conn.Close()
	orders, err := sess.GetOrders(ctx, ormo.GetOrdersArgs{TaskID: task, Status: 2, CloseAfter: sinceMS})
	if err != nil {
		return nil, unavailable("the order history cannot be read")
	}
	out := make(map[string]*ormo.InOutOrder, len(orders))
	// the paper accounts of a bot share one history task, so the task alone does not tell the account of an order
	owner, owned := a.core.Deps.OwnerAccount()
	mine := strings.Join([]string{owner.VenueSessionIdentity, owner.Account, owner.SettlementDomain, ""}, "|")
	for _, od := range orders {
		key := od.GetInfoString(ormo.OdInfoArchiveKey)
		if od.Status < ormo.InOutStatusFullExit || key != "" && (!owned || !strings.HasPrefix(key, mine)) {
			continue
		}
		out[strconv.FormatInt(od.ID, 10)] = od
		if key != "" && (out[key] == nil || out[key].ExitAt <= od.ExitAt) {
			out[key] = od
		}
	}
	return out, nil
}

// openOrders are the IDs of the orders of the account that are not closed: the ones the run holds and those its history
// has as open.
func (a *API) openOrders(ctx context.Context, account string) (map[string]bool, error) {
	out := map[string]bool{}
	if held, lock := a.core.OpenOrders(account); lock != nil {
		lock.Lock()
		for id := range held {
			out[strconv.FormatInt(id, 10)] = true
		}
		lock.Unlock()
	}
	task := a.core.TaskID(account)
	if task <= 0 {
		return out, nil
	}
	sess, conn, err := a.core.OrderReadConn(ctx)
	if err != nil {
		return nil, unavailable("the order history cannot be read")
	}
	defer conn.Close()
	orders, err := sess.GetOrders(ctx, ormo.GetOrdersArgs{TaskID: task, Status: 1})
	if err != nil {
		return nil, unavailable("the order history cannot be read")
	}
	for _, od := range orders {
		out[strconv.FormatInt(od.ID, 10)] = true
	}
	return out, nil
}

// outcomesSince is the time from which on it is kept what postures did to entries.
func (a *API) outcomesSince() int64 {
	cfg := a.core.ConfigView()
	if cfg == nil || cfg.AIAdvice == nil {
		return 0
	}
	return a.now().Add(-cfg.AIAdvice.OutcomeKeep()).UnixMilli()
}

func (a *API) score(ctx context.Context, account string, in scoreIn) (scoreOut, error) {
	out := scoreOut{ShareAccountData: a.shareAccountData(), MinSamples: minSamples, Groups: []scoreGroup{}}
	svc := a.service()
	if svc == nil {
		return out, nil
	}
	out.Enabled, out.Note = true, scoreNote
	store, err := storeOf(svc)
	if err != nil {
		return out, err
	}
	// each kind has limits of its own: reviews, which are many, must not push postures out of their score
	kinds := []llm.Kind{llm.Kind(in.Kind)}
	if in.Kind == "" {
		kinds = []llm.Kind{llm.KindPosture, llm.KindEntry, llm.KindExit, llm.KindPropose}
	}
	var found []llm.Record
	var outcomes []llm.Outcome
	for _, kind := range kinds {
		part, err := records(ctx, svc, account, llm.Query{Kind: kind, Status: llm.StatusOK, FromMS: in.FromMS, ToMS: in.ToMS, Newest: true, Limit: maxScored + 1})
		if err != nil {
			return out, err
		}
		if len(part) == 0 {
			continue
		}
		if len(part) > maxScored {
			part, out.Truncated = part[:maxScored], true
		}
		rows, err := store.Outcomes(ctx, llm.Query{Kind: kind, Status: llm.StatusOK, Account: account, Identity: svc.Identity(),
			FromMS: in.FromMS, ToMS: in.ToMS, Newest: true, Limit: maxScored}, maxOutcomes+1)
		if err != nil {
			return out, unavailable("the decision store cannot be read")
		}
		if len(rows) > maxOutcomes {
			rows, out.Truncated = rows[:maxOutcomes], true
		}
		found, outcomes = append(found, part...), append(outcomes, rows...)
	}
	out.Decisions = len(found)
	to := links{keptSince: a.outcomesSince()}
	// an order closes after the decision about it was asked, so older exits cannot be linked
	if len(found) > 0 && (slices.ContainsFunc(found, func(r llm.Record) bool { return r.OrderID != "" }) ||
		slices.ContainsFunc(outcomes, func(o llm.Outcome) bool { return o.OrderRef != (llm.OrderRef{}) })) {
		since := slices.MinFunc(found, func(x, y llm.Record) int { return cmp.Compare(x.AskedMS, y.AskedMS) }).AskedMS
		// open ones first: an order that closes in between is then found closed
		if to.open, err = a.openOrders(ctx, account); err != nil {
			return out, err
		}
		if to.closed, err = a.closedOrders(ctx, account, since); err != nil {
			return out, err
		}
	}
	out.Groups = scoreRecords(found, outcomes, to, out.ShareAccountData)
	return out, nil
}
