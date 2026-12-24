package advice

import (
	"context"
	"database/sql"
	"errors"
	"slices"
	"strings"
)

// Outcome is what an ok posture did to one new entry, or in mode shadow would have done. A posture decides many
// entries, so the link between a decision and its orders is kept here and not in the record.
type Outcome struct {
	ID           string  `json:"id"` // of the entry, given by the gate
	RecordID     string  `json:"record_id"`
	AtMS         int64   `json:"at_ms"`
	Instrument   string  `json:"instrument"` // <market>@<symbol>
	Side         string  `json:"side"`       // long | short
	Act          Effect  `json:"act"`        // passed | reduced | blocked
	Ratio        float64 `json:"ratio"`      // fraction of the size left, 0 when blocked
	Reason       string  `json:"reason"`     // code of a blocked entry
	Hypothetical bool    `json:"hypothetical"`
	OrderRef
}

// OrderRef names the order an entry became; it is empty while no order is known. HistoryKey is the key of its row in
// the order history, which has an ID of its own there.
type OrderRef struct {
	ID         string `json:"order_id"`
	HistoryKey string `json:"history_key"`
}

const outcomeSchema = `
CREATE TABLE IF NOT EXISTS outcomes (
 id TEXT PRIMARY KEY, record_id TEXT NOT NULL, at_ms INTEGER NOT NULL, instrument TEXT NOT NULL, side TEXT NOT NULL,
 act TEXT NOT NULL, ratio REAL NOT NULL, reason TEXT NOT NULL, hypothetical INTEGER NOT NULL, order_id TEXT NOT NULL,
 history_key TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS outcomes_record ON outcomes(record_id, at_ms);`

func outcomeColumns(o *Outcome) []column {
	return []column{{"id", &o.ID}, {"record_id", &o.RecordID}, {"at_ms", &o.AtMS}, {"instrument", &o.Instrument},
		{"side", &o.Side}, {"act", &o.Act}, {"ratio", &o.Ratio}, {"reason", &o.Reason},
		{"hypothetical", &o.Hypothetical}, {"order_id", &o.OrderRef.ID}, {"history_key", &o.HistoryKey}}
}

func splitColumns(cols []column) (names []string, values []any) {
	for _, c := range cols {
		names = append(names, c.name)
		values = append(values, c.value)
	}
	return names, values
}

// AddOutcomes stores the rows and then the orders, keyed by the ID of the entry, in one transaction. A
// row keeps the first content and the first order it gets; an order of an unknown entry is ignored.
func (s *sqliteStore) AddOutcomes(ctx context.Context, rows []Outcome, orders map[string]OrderRef) error {
	for _, o := range rows {
		if o.ID == "" || o.RecordID == "" || !slices.Contains([]Effect{EffectPassed, EffectReduced, EffectBlocked}, o.Act) {
			return errors.New("advice: an outcome needs an ID, a record and what was done")
		}
	}
	return s.write(ctx, func(tx *sql.Tx) error {
		for _, o := range rows {
			names, values := splitColumns(outcomeColumns(&o))
			if _, err := tx.Exec("INSERT OR IGNORE INTO outcomes ("+strings.Join(names, ",")+") VALUES (?"+
				strings.Repeat(",?", len(names)-1)+")", values...); err != nil {
				return err
			}
		}
		for id, order := range orders {
			if _, err := tx.Exec("UPDATE outcomes SET order_id=?, history_key=? WHERE id=? AND order_id='' AND history_key=''", order.ID, order.HistoryKey, id); err != nil {
				return err
			}
		}
		return nil
	})
}

// Outcomes returns the newest outcomes of the decisions q selects, at most limit of them (0 = all), newest first.
func (s *sqliteStore) Outcomes(ctx context.Context, q Query, limit int) (out []Outcome, err error) {
	err = retryBusy(ctx, func() error {
		out, err = s.outcomes(ctx, q, limit)
		return err
	})
	return out, err
}

func (s *sqliteStore) outcomes(ctx context.Context, q Query, limit int) ([]Outcome, error) {
	records, args := buildQuery(q)
	names, _ := splitColumns(outcomeColumns(&Outcome{}))
	text := "SELECT " + strings.Join(names, ",") + " FROM outcomes WHERE record_id IN (SELECT id FROM (" + records + ")) ORDER BY at_ms DESC, id DESC"
	if limit > 0 {
		text += " LIMIT ?"
		args = append(args, limit)
	}
	rows, err := s.reads.QueryContext(ctx, text, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Outcome
	for rows.Next() {
		var o Outcome
		_, targets := splitColumns(outcomeColumns(&o))
		if err := rows.Scan(targets...); err != nil {
			return nil, err
		}
		out = append(out, o)
	}
	return out, rows.Err()
}
