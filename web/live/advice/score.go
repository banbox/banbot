package advice

import (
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
)

const scoreNote = "Descriptive figures of recorded decisions linked to closed orders by order_id; open positions are not counted. " +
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
	Truncated        bool         `json:"truncated" jsonschema:"only the newest decisions of the range were read; narrow it"`
	Groups           []scoreGroup `json:"groups"`
	Note             string       `json:"note,omitempty"`
}

type scoreGroup struct {
	Model         string `json:"model"`
	PromptID      string `json:"prompt_id" jsonschema:"empty for pushed postures"`
	PromptVersion string `json:"prompt_version"`
	Decisions     int    `json:"decisions"`
	NoOrder       int    `json:"no_order" jsonschema:"decisions linked to no order"`
	NotClosed     int    `json:"not_closed" jsonschema:"linked order is still open or not in this run's history; excluded"`
	Unscored      int    `json:"unscored" jsonschema:"closed, but of a kind or with a result that cannot be judged"`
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

// scoreRecords links ok records to closed orders (keyed by order ID) and groups them by model and prompt.
func scoreRecords(records []llm.Record, closed map[string]*ormo.InOutOrder, share bool) []scoreGroup {
	groups := map[groupKey]*scoreGroup{}
	follow, hypo := map[groupKey]*tally{}, map[groupKey]*tally{}
	for _, r := range records {
		if r.Status != llm.StatusOK {
			continue
		}
		key := groupKey{r.Model, r.PromptID, r.PromptVersion}
		g := groups[key]
		if g == nil {
			g = &scoreGroup{Model: key.model, PromptID: key.promptID, PromptVersion: key.promptVersion}
			g.IfEnforced.Hypothetical = true
			groups[key], follow[key], hypo[key] = g, &tally{}, &tally{}
		}
		g.Decisions++
		if r.OrderID == "" {
			g.NoOrder++
			continue
		}
		od := closed[r.OrderID]
		if od == nil {
			g.NotClosed++
			continue
		}
		side := llm.SideLong
		if od.Short {
			side = llm.SideShort
		}
		scale, sized := scaleOf(r, side)
		if !sized || !finite(od.Profit) || !finite(od.ProfitRate) {
			g.Unscored++
			continue
		}
		confidence := answerOf(r).Confidence
		if r.Mode != llm.ModeShadow {
			// an applied decision that let the order through was right when the order made money
			follow[key].add(confidence, od.Profit, od.ProfitRate, od.Profit)
			if od.Profit > 0 {
				g.Followed.Wins++
			}
			continue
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
		hypo[key].add(confidence, hit, (scale-1)*od.ProfitRate, (scale-1)*od.Profit)
	}
	out := make([]scoreGroup, 0, len(groups))
	for key, g := range groups {
		f, h := follow[key], hypo[key]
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

// closedOrders are the closed orders of the account that exited at or after sinceMS, by order ID.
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
	for _, od := range orders {
		if od.Status >= ormo.InOutStatusFullExit {
			out[strconv.FormatInt(od.ID, 10)] = od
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
	var closed map[string]*ormo.InOutOrder
	// an order closes after the decision about it was asked, so older exits cannot be linked
	if slices.ContainsFunc(found, func(r llm.Record) bool { return r.OrderID != "" }) {
		since := found[len(found)-1].AskedMS
		if closed, err = a.closedOrders(ctx, account, since); err != nil {
			return out, err
		}
	}
	out.Groups = scoreRecords(found, closed, out.ShareAccountData)
	return out, nil
}
