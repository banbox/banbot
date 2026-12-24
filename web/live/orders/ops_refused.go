package orders

import (
	"context"
	"strings"

	"github.com/banbox/banbot/strat/engine"
	"github.com/banbox/banbot/web/op"
)

type refusedEntriesIn struct {
	op.PageIn
	FromMS   int64  `json:"from_ms,omitempty" query:"from_ms" validate:"gte=0"`
	ToMS     int64  `json:"to_ms,omitempty" query:"to_ms" validate:"gte=0" jsonschema:"Exclusive upper time bound"`
	Code     string `json:"code,omitempty" query:"code" validate:"max=64"`
	Pair     string `json:"pair,omitempty" query:"pair" validate:"max=100"`
	Strategy string `json:"strategy,omitempty" query:"strategy" validate:"max=100"`
}

// refusedEntry is one strategy entry the engine refused.
type refusedEntry struct {
	TimeMS    int64  `json:"time_ms"`
	Account   string `json:"account"`
	Pair      string `json:"pair"`
	Strategy  string `json:"strategy"`
	TimeFrame string `json:"timeframe,omitempty"`
	Side      string `json:"side" jsonschema:"long or short"`
	Tag       string `json:"tag,omitempty" jsonschema:"Entry tag chosen by the strategy (untrusted text)"`
	Code      string `json:"code"`
	// Detail is the engine's short note; AdviceRecordID is the decision behind an advice refusal.
	Detail         string `json:"detail,omitempty"`
	AdviceRecordID string `json:"advice_record_id,omitempty"`
}

// refusedEntriesOut is a page of refusals, newest first. The list is kept in memory: it covers since_ms (the
// start of the dashboard) to now, holds at most capacity refusals, and dropped counts the ones not kept.
type refusedEntriesOut struct {
	Items      []refusedEntry `json:"items"`
	NextCursor string         `json:"next_cursor,omitempty"`
	SinceMS    int64          `json:"since_ms,omitempty"`
	Capacity   int            `json:"capacity"`
	Dropped    int64          `json:"dropped,omitempty"`
}

// Next implements op.Cursorer.
func (o refusedEntriesOut) Next() string { return o.NextCursor }

const adviceRecordPrefix = "advice record "

func (h *Orders) listRefusedEntries(_ context.Context, account string, in refusedEntriesIn) (refusedEntriesOut, error) {
	before, err := op.ParseIntCursor(in.Cursor)
	if err != nil {
		return refusedEntriesOut{}, err
	}
	var view engine.RefusalView
	if h.Deps.Strategies != nil {
		view = h.Deps.Strategies.Refusals(account)
	}
	out := refusedEntriesOut{Items: []refusedEntry{}, SinceMS: view.SinceMS, Capacity: view.Capacity, Dropped: view.Dropped}
	var lastSeq int64
	for _, r := range view.Records {
		if before > 0 && r.Seq >= before || in.FromMS > 0 && r.TimeMS < in.FromMS || in.ToMS > 0 && r.TimeMS >= in.ToMS ||
			in.Code != "" && r.Code != in.Code || in.Pair != "" && r.Pair != in.Pair || in.Strategy != "" && r.Strategy != in.Strategy {
			continue
		}
		if len(out.Items) == in.Limit {
			out.NextCursor = op.IntCursor(lastSeq)
			break
		}
		lastSeq = r.Seq
		row := refusedEntry{TimeMS: r.TimeMS, Account: r.Account, Pair: r.Pair, Strategy: r.Strategy, TimeFrame: r.TimeFrame,
			Side: "long", Tag: r.Tag, Code: r.Code, Detail: r.Msg}
		if r.Short {
			row.Side = "short"
		}
		if id, ok := strings.CutPrefix(r.Msg, adviceRecordPrefix); ok {
			row.AdviceRecordID, row.Detail = id, ""
		}
		out.Items = append(out.Items, row)
	}
	return out, nil
}
