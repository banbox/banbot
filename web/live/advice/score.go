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
	"A posture is judged by every entry it decided; entries under one posture are not independent of each other. " +
	"if_enforced is hypothetical: what shadow decisions would have changed had they been applied, ignoring every knock-on effect. " +
	"Neither is evidence of a benefit."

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
	// Entries, Blocked and Unlinked count the entries postures decided, one decision may have many.
	Entries   int `json:"entries" jsonschema:"entries decided by postures"`
	Blocked   int `json:"blocked" jsonschema:"entries an applied posture refused; no order exists to judge them by"`
	Unlinked  int `json:"unlinked" jsonschema:"entries let through without a known order: refused later, or the link was not recorded"`
	NotClosed int `json:"not_closed" jsonschema:"linked order is still open or not in this run's history; excluded"`
	Unscored  int `json:"unscored" jsonschema:"closed, but of a kind or with a result that cannot be judged"`
	// Followed are applied decisions, judged by the closed order they let through.
	Followed followed `json:"followed"`
	// IfEnforced are shadow decisions, which were never applied.
	IfEnforced ifEnforced `json:"if_enforced"`
}

// rates are present from minSamples samples on.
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
	Wins    int `json:"wins" jsonschema:"closed orders with a positive result"`
	rates
	MeanProfitRate *float64 `json:"mean_profit_rate,omitempty"`
	ProfitSum      *float64 `json:"profit_sum,omitempty" jsonschema:"only with ai_advice.share_account_data"`
}

type ifEnforced struct {
	Hypothetical bool `json:"hypothetical"`
	Samples      int  `json:"samples"`
	WouldBlock   int  `json:"would_block"`
	WouldScale   int  `json:"would_scale"`
	Unchanged    int  `json:"unchanged"`
	rates
	// MeanProfitRateDiff is the mean of (scale-1) times the profit rate of the closed order.
	MeanProfitRateDiff *float64 `json:"mean_profit_rate_diff,omitempty"`
	ProfitDiff         *float64 `json:"profit_diff,omitempty" jsonschema:"sum of (scale-1) times profit; only with ai_advice.share_account_data"`
}

// tally collects the samples of one section of a group.
type tally struct {
	items        []llm.Scored
	rate, amount float64
}

func (t *tally) add(confidence, hitValue, rate, amount float64) {
	t.items = append(t.items, llm.Scored{Confidence: confidence, PnL: hitValue})
	t.rate += rate
	t.amount += amount
}

func (t *tally) rates() (rates, *float64, *float64) {
	report := llm.Score(t.items)
	if report.Samples < minSamples {
		return rates{}, nil, nil
	}
	r := rates{HitRate: &report.HitRate, Brier: &report.Brier}
	for _, b := range report.Buckets {
		r.Buckets = append(r.Buckets, bucket(b))
	}
	mean, sum := t.rate/float64(len(t.items)), t.amount
	return r, &mean, &sum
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

// scoring collects the samples of the groups. closed is what closedOrders returns.
type scoring struct {
	closed       map[string]*ormo.InOutOrder
	groups       map[groupKey]*scoreGroup
	follow, hypo map[groupKey]*tally
}

func (s *scoring) group(r llm.Record) (groupKey, *scoreGroup) {
	key := groupKey{r.Model, r.PromptID, r.PromptVersion}
	g := s.groups[key]
	if g == nil {
		g = &scoreGroup{Model: key.model, PromptID: key.promptID, PromptVersion: key.promptVersion}
		g.IfEnforced.Hypothetical = true
		s.groups[key], s.follow[key], s.hypo[key] = g, &tally{}, &tally{}
	}
	return key, g
}

// order judges one order by the fraction of its size a decision allowed; scaleOf gives it from the side of the order,
// and false when the decision sizes no entry.
func (s *scoring) order(r llm.Record, orderID string, shadow bool, scaleOf func(side string) (float64, bool)) {
	key, g := s.group(r)
	od := s.closed[orderID]
	if od == nil {
		g.NotClosed++
		return
	}
	side := llm.SideLong
	if od.Short {
		side = llm.SideShort
	}
	scale, sized := scaleOf(side)
	if !sized || !finite(od.Profit) || !finite(od.ProfitRate) {
		g.Unscored++
		return
	}
	confidence := answerOf(r).Confidence
	if !shadow {
		// an applied decision that let the order through was right when the order made money
		s.follow[key].add(confidence, od.Profit, od.ProfitRate, od.Profit)
		if od.Profit > 0 {
			g.Followed.Wins++
		}
		return
	}
	e := &g.IfEnforced
	hit := od.Profit
	switch {
	case scale == 0:
		e.WouldBlock++
		hit = -od.Profit // blocking was right when the order lost
	case scale < 1:
		e.WouldScale++
	default:
		e.Unchanged++
	}
	s.hypo[key].add(confidence, hit, (scale-1)*od.ProfitRate, (scale-1)*od.Profit)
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
	default:
		s.order(r, historyRef(o.OrderRef), o.Hypothetical, func(string) (float64, bool) { return o.Ratio, true })
	}
}

// scoreRecords links ok records to closed orders and groups them by model and prompt: a posture through the entries it
// decided (outcomes), any other decision through its own order.
func scoreRecords(records []llm.Record, outcomes []llm.Outcome, closed map[string]*ormo.InOutOrder, share bool) []scoreGroup {
	s := &scoring{closed: closed, groups: map[groupKey]*scoreGroup{}, follow: map[groupKey]*tally{}, hypo: map[groupKey]*tally{}}
	byRecord := map[string][]llm.Outcome{}
	for _, o := range outcomes {
		byRecord[o.RecordID] = append(byRecord[o.RecordID], o)
	}
	for _, r := range records {
		if r.Status != llm.StatusOK {
			continue
		}
		_, g := s.group(r)
		g.Decisions++
		entries := byRecord[r.ID]
		for _, o := range entries {
			s.entry(r, o)
		}
		switch {
		case len(entries) > 0:
		case r.OrderID == "":
			g.NoOrder++
		default:
			s.order(r, r.OrderID, r.Mode == llm.ModeShadow, func(side string) (float64, bool) { return scaleOf(r, side) })
		}
	}
	return s.report(share)
}

// report finishes the groups in a stable order.
func (s *scoring) report(share bool) []scoreGroup {
	out := make([]scoreGroup, 0, len(s.groups))
	for key, g := range s.groups {
		f, h := s.follow[key], s.hypo[key]
		g.Followed.Samples, g.IfEnforced.Samples = len(f.items), len(h.items)
		var sum *float64
		g.Followed.rates, g.Followed.MeanProfitRate, sum = f.rates()
		if share {
			g.Followed.ProfitSum = sum
		}
		g.IfEnforced.rates, g.IfEnforced.MeanProfitRateDiff, sum = h.rates()
		if share {
			g.IfEnforced.ProfitDiff = sum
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

func (a *API) score(ctx context.Context, account string, in scoreIn) (scoreOut, error) {
	out := scoreOut{ShareAccountData: a.shareAccountData(), MinSamples: minSamples, Groups: []scoreGroup{}}
	svc := a.service()
	if svc == nil {
		return out, nil
	}
	out.Enabled, out.Note = true, scoreNote
	found, err := records(ctx, svc, account, llm.Query{Kind: llm.Kind(in.Kind), Status: llm.StatusOK,
		FromMS: in.FromMS, ToMS: in.ToMS, Newest: true, Limit: maxScored + 1})
	if err != nil {
		return out, err
	}
	if len(found) > maxScored {
		found, out.Truncated = found[:maxScored], true
	}
	out.Decisions = len(found)
	outcomes, err := svc.Store().Outcomes(ctx, llm.Query{Kind: llm.Kind(in.Kind), Status: llm.StatusOK, Account: account,
		FromMS: in.FromMS, ToMS: in.ToMS, Newest: true, Limit: maxScored}, maxOutcomes+1)
	if err != nil {
		return out, unavailable("the decision store cannot be read")
	}
	if len(outcomes) > maxOutcomes {
		outcomes, out.Truncated = outcomes[:maxOutcomes], true
	}
	var closed map[string]*ormo.InOutOrder
	// an order closes after the decision about it was asked, so older exits cannot be linked
	if len(found) > 0 && (slices.ContainsFunc(found, func(r llm.Record) bool { return r.OrderID != "" }) ||
		slices.ContainsFunc(outcomes, func(o llm.Outcome) bool { return o.OrderRef != (llm.OrderRef{}) })) {
		since := found[len(found)-1].AskedMS
		if closed, err = a.closedOrders(ctx, account, since); err != nil {
			return out, err
		}
	}
	out.Groups = scoreRecords(found, outcomes, closed, out.ShareAccountData)
	return out, nil
}
