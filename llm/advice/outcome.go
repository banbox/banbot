package advice

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"slices"
	"strings"
)

// TriggerApply is the Trigger of the row that says what ai_advice.review.apply did with an answer: Act is what was
// done, dropped when nothing was, with the reason in Reason, Ratio the share of the order's size left, Quote the price
// it was taken at and AtMS the bar. In mode shadow it is hypothetical.
const TriggerApply = "apply"

// Outcome is what an ok posture did to one new entry, or in mode shadow would have done. A posture decides many
// entries, so the link between a decision and its orders is kept here and not in the record. A review of a single order
// has one row too, always hypothetical: the order it was about and what it suggested.
//
// An entry has a row of its own, except that the entries an applied posture refused for one instrument, side and
// reason share one: no order can follow from them, and a strategy may ask again at every bar. What mode shadow would
// have refused still becomes an order, so it keeps its row. A row belongs to the run of its record.
type Outcome struct {
	ID         string `json:"id"` // of the entry, given by the gate; made by the store for a shared row
	RecordID   string `json:"record_id"`
	AtMS       int64  `json:"at_ms"`      // of the first entry
	LastMS     int64  `json:"last_ms"`    // of the last entry; AddOutcomes takes AtMS for 0
	Count      int64  `json:"count"`      // entries of the row; AddOutcomes takes 1 for 0
	Instrument string `json:"instrument"` // <market>@<symbol>
	Side       string `json:"side"`       // long | short
	Act        Effect `json:"act"`        // passed | reduced | blocked; an exit review also exited | stop_moved
	// Ratio is the fraction of the size left to an entry, 0 when blocked. In the row of an exit review it is the
	// fraction of the position that would be closed.
	Ratio        float64 `json:"ratio"`
	Reason       string  `json:"reason"` // code of a blocked entry
	Hypothetical bool    `json:"hypothetical"`
	// The fields below belong to the rows of reviews; AtMS is then when the answer became visible.
	Trigger string  `json:"trigger,omitempty"` // entry | cadence | adverse | apply; "" in the row of a posture
	Quote   float64 `json:"quote,omitempty"`   // price an exit would have had when the answer arrived, 0 = unknown
	Held    float64 `json:"held,omitempty"`    // share of the position still held then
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
 id TEXT PRIMARY KEY, record_id TEXT NOT NULL, at_ms INTEGER NOT NULL, last_ms INTEGER NOT NULL,
 count INTEGER NOT NULL, instrument TEXT NOT NULL, side TEXT NOT NULL,
 act TEXT NOT NULL, ratio REAL NOT NULL, reason TEXT NOT NULL, hypothetical INTEGER NOT NULL, order_id TEXT NOT NULL,
 history_key TEXT NOT NULL, trigger_kind TEXT NOT NULL DEFAULT '', quote REAL NOT NULL DEFAULT 0,
 held REAL NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS outcomes_record ON outcomes(record_id, at_ms);
CREATE INDEX IF NOT EXISTS outcomes_last ON outcomes(last_ms);`

func outcomeColumns(o *Outcome) []column {
	return []column{{"id", &o.ID}, {"record_id", &o.RecordID}, {"at_ms", &o.AtMS}, {"last_ms", &o.LastMS},
		{"count", &o.Count}, {"instrument", &o.Instrument},
		{"side", &o.Side}, {"act", &o.Act}, {"ratio", &o.Ratio}, {"reason", &o.Reason},
		{"hypothetical", &o.Hypothetical}, {"order_id", &o.OrderRef.ID}, {"history_key", &o.HistoryKey},
		{"trigger_kind", &o.Trigger}, {"quote", &o.Quote}, {"held", &o.Held}}
}

func splitColumns(cols []column) (names []string, values []any) {
	for _, c := range cols {
		names = append(names, c.name)
		values = append(values, c.value)
	}
	return names, values
}

// complete fills in what a caller may leave out and gives the refusals that share a row one ID.
func (o Outcome) complete() Outcome {
	o.LastMS, o.Count = max(o.LastMS, o.AtMS), max(o.Count, 1)
	if o.shared() {
		key, _ := json.Marshal([]string{o.RecordID, o.Instrument, o.Side, o.Reason}) // strings always marshal
		sum := sha256.Sum256(key)
		o.ID = "blocked-" + hex.EncodeToString(sum[:16])
	}
	return o
}

func (o Outcome) shared() bool { return o.Act == EffectBlocked && !o.Hypothetical && o.Trigger == "" }

// AddOutcomes stores the rows and then the orders, keyed by the ID of the entry, in one transaction. The row of an
// entry keeps the first content and the first order it gets, a shared row counts on; an order of an unknown entry is
// ignored.
func (s *sqliteStore) AddOutcomes(ctx context.Context, rows []Outcome, orders map[string]OrderRef) error {
	for _, o := range rows {
		acts := []Effect{EffectPassed, EffectReduced, EffectBlocked}
		if o.Trigger != "" && o.Hypothetical || o.Trigger == TriggerApply {
			acts = append(acts, EffectExited, EffectStopMoved)
		}
		if o.Trigger == TriggerApply {
			acts = append(acts, EffectDropped, EffectStopHeld)
		}
		if o.ID == "" || o.RecordID == "" || !slices.Contains(acts, o.Act) {
			return errors.New("advice: an outcome needs an ID, a record and what was done")
		}
	}
	return s.write(ctx, func(tx *sql.Tx) error {
		for _, o := range rows {
			o = o.complete()
			again := " ON CONFLICT(id) DO NOTHING"
			if o.shared() {
				again = " ON CONFLICT(id) DO UPDATE SET count=count+excluded.count, at_ms=min(at_ms,excluded.at_ms), last_ms=max(last_ms,excluded.last_ms)"
			}
			names, values := splitColumns(outcomeColumns(&o))
			if _, err := tx.Exec("INSERT INTO outcomes ("+strings.Join(names, ",")+") VALUES (?"+
				strings.Repeat(",?", len(names)-1)+")"+again, values...); err != nil {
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

// upgradeTables adds the columns that tables of an earlier version lack. Old decisions belong to no run.
func upgradeTables(tx *sql.Tx) error {
	for _, add := range []struct{ table, column, change string }{
		{"decisions", "identity", "ALTER TABLE decisions ADD COLUMN identity TEXT NOT NULL DEFAULT '';"},
		{"outcomes", "count", `ALTER TABLE outcomes ADD COLUMN last_ms INTEGER NOT NULL DEFAULT 0;
ALTER TABLE outcomes ADD COLUMN count INTEGER NOT NULL DEFAULT 1;
UPDATE outcomes SET last_ms=at_ms;`},
		{"outcomes", "trigger_kind", "ALTER TABLE outcomes ADD COLUMN trigger_kind TEXT NOT NULL DEFAULT '';"},
		{"outcomes", "quote", "ALTER TABLE outcomes ADD COLUMN quote REAL NOT NULL DEFAULT 0;"},
		{"outcomes", "held", "ALTER TABLE outcomes ADD COLUMN held REAL NOT NULL DEFAULT 0;"},
	} {
		var columns, there int
		err := tx.QueryRow("SELECT count(*), count(CASE WHEN name=? THEN 1 END) FROM pragma_table_info(?)", add.column, add.table).Scan(&columns, &there)
		if err != nil {
			return err
		}
		if columns == 0 || there > 0 {
			continue
		}
		if _, err = tx.Exec(add.change); err != nil {
			return err
		}
	}
	return nil
}

// outcomePrune is how many rows one transaction of PruneOutcomes deletes, which bounds how long others wait.
const outcomePrune = 2000

// PruneOutcomes deletes the rows of a run whose last entry was before beforeMS and returns how many. Rows of decisions
// without an identity go with those of the account they name. The decisions stay.
func (s *sqliteStore) PruneOutcomes(ctx context.Context, identity, account string, beforeMS int64) (int64, error) {
	var total int64
	for {
		var n int64
		err := s.write(ctx, func(tx *sql.Tx) error {
			res, err := tx.Exec(`DELETE FROM outcomes WHERE id IN (SELECT o.id FROM outcomes o JOIN decisions d ON d.id=o.record_id
 WHERE o.last_ms<? AND (d.identity=? OR d.identity='' AND d.account=?) LIMIT ?)`, beforeMS, identity, account, outcomePrune)
			if err != nil {
				return err
			}
			n, err = res.RowsAffected()
			return err
		})
		if err != nil {
			return total, err
		}
		if total += n; n < outcomePrune {
			return total, nil
		}
	}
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
