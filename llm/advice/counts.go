package advice

import (
	"context"
	"database/sql"
	"strings"
)

// The reads below count outcome rows for a dashboard. Each names a run and an account, and counts entries, not rows.

// EffectCount is how many entries of one decision had one result. Reviews of single orders are not counted.
type EffectCount struct {
	RecordID string
	Act      Effect
	Count    int64
}

// Refusal is the refused entries of one decision, instrument, side and reason.
type Refusal struct {
	RecordID, Instrument, Side, Reason string
	Count, FirstMS, LastMS             int64
}

// DayCounts is what an applied posture refused and what reviews would have done since a time.
type DayCounts struct {
	ByReason map[string]int64 // refused entries by their code
	Refused  []Refusal        // the newest, at most the limit asked for
	More     bool             // there are further ones
	// Earlier tells that a counted row holds entries of before the time as well: refusals share a row.
	Earlier bool
	Reviews map[Effect]int64 // answered reviews by what their answer asked for, applied or not
}

// runScope selects outcomes (o) of the decisions (d) of one run and account.
const runScope = " FROM outcomes o JOIN decisions d ON d.id=o.record_id WHERE d.identity=? AND d.account=? AND "

// EffectCounts counts what the decisions of ids did, or in mode shadow would have done, to new entries.
func (s *sqliteStore) EffectCounts(ctx context.Context, identity, account string, ids []string) (out []EffectCount, err error) {
	if identity == "" || account == "" || len(ids) == 0 {
		return nil, nil
	}
	args := []any{identity, account}
	for _, id := range ids {
		args = append(args, id)
	}
	text := "SELECT o.record_id, o.act, sum(o.count)" + runScope + "o.trigger_kind='' AND o.record_id IN (?" +
		strings.Repeat(",?", len(ids)-1) + ") GROUP BY o.record_id, o.act"
	err = retryBusy(ctx, func() error {
		out = nil
		return s.each(ctx, text, args, func(rows *sql.Rows) error {
			var c EffectCount
			err := rows.Scan(&c.RecordID, &c.Act, &c.Count)
			out = append(out, c)
			return err
		})
	})
	return out, err
}

// CountsSince counts the refusals and reviews of a run and account since sinceMS, listing at most limit refusals.
func (s *sqliteStore) CountsSince(ctx context.Context, identity, account string, sinceMS int64, limit int) (out DayCounts, err error) {
	if identity == "" || account == "" {
		return DayCounts{}, nil
	}
	args := []any{identity, account, sinceMS}
	// an entry a model proposed and did not get is no refusal of an entry the run wanted
	refused := runScope + "o.last_ms>=? AND o.act='blocked' AND o.hypothetical=0 AND o.trigger_kind<>'" + TriggerApply + "' AND d.kind<>'" + string(KindPropose) + "'"
	err = retryBusy(ctx, func() error {
		out = DayCounts{ByReason: map[string]int64{}, Reviews: map[Effect]int64{}}
		err := s.each(ctx, "SELECT o.reason, sum(o.count), min(o.at_ms)"+refused+" GROUP BY o.reason", args, func(rows *sql.Rows) error {
			var reason string
			var count, first int64
			err := rows.Scan(&reason, &count, &first)
			out.ByReason[reason] = count
			out.Earlier = out.Earlier || first < sinceMS
			return err
		})
		if err != nil {
			return err
		}
		text := "SELECT o.record_id, o.instrument, o.side, o.reason, sum(o.count), min(o.at_ms), max(o.last_ms) AS newest" + refused +
			" GROUP BY o.record_id, o.instrument, o.side, o.reason ORDER BY newest DESC, o.record_id LIMIT ?"
		err = s.each(ctx, text, append(args[:3:3], max(limit, 0)+1), func(rows *sql.Rows) error {
			var r Refusal
			err := rows.Scan(&r.RecordID, &r.Instrument, &r.Side, &r.Reason, &r.Count, &r.FirstMS, &r.LastMS)
			out.Refused = append(out.Refused, r)
			return err
		})
		if err != nil {
			return err
		}
		if len(out.Refused) > max(limit, 0) {
			out.Refused, out.More = out.Refused[:max(limit, 0)], true
		}
		return s.each(ctx, "SELECT o.act, sum(o.count)"+runScope+"o.last_ms>=? AND o.trigger_kind NOT IN ('', '"+TriggerApply+"') GROUP BY o.act", args, func(rows *sql.Rows) error {
			var act Effect
			var count int64
			err := rows.Scan(&act, &count)
			out.Reviews[act] = count
			return err
		})
	})
	return out, err
}

func (s *sqliteStore) each(ctx context.Context, text string, args []any, scan func(*sql.Rows) error) error {
	rows, err := s.reads.QueryContext(ctx, text, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		if err := scan(rows); err != nil {
			return err
		}
	}
	return rows.Err()
}
