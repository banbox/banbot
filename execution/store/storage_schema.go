package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
)

const migrationSchema = `CREATE TABLE IF NOT EXISTS exec_migration(account TEXT NOT NULL,id TEXT NOT NULL,source_hash TEXT NOT NULL,source_version TEXT NOT NULL,schema_version INTEGER NOT NULL,state TEXT NOT NULL,payload TEXT NOT NULL,PRIMARY KEY(account,id));
CREATE TABLE IF NOT EXISTS exec_legacy_source(account TEXT NOT NULL,migration_id TEXT NOT NULL,strategy TEXT NOT NULL,lot TEXT NOT NULL,payload TEXT NOT NULL,PRIMARY KEY(account,strategy,lot),FOREIGN KEY(account,migration_id) REFERENCES exec_migration(account,id));`

// Projection cursors and strategy snapshots share physical storage, while
// their typed APIs keep highwater/monotonicity and JSON snapshot rules separate.
const checkpointSchema = `CREATE TABLE IF NOT EXISTS exec_checkpoint(
account TEXT NOT NULL,kind TEXT NOT NULL,strategy TEXT NOT NULL,name TEXT NOT NULL,
checkpoint INTEGER,payload TEXT,PRIMARY KEY(account,kind,strategy,name),
CHECK((kind='projection' AND strategy='' AND checkpoint IS NOT NULL AND checkpoint>=0 AND payload IS NULL)
OR (kind='strategy' AND strategy<>'' AND checkpoint IS NULL AND payload IS NOT NULL AND json_valid(payload))));`

func tableExists(transaction any, name string) (bool, error) {
	switch scope := transaction.(type) {
	case *sql.Tx:
		var n int
		err := scope.QueryRow("SELECT count(*) FROM sqlite_master WHERE type='table' AND name=?", name).Scan(&n)
		return n != 0, err
	case *StoreTxn:
		return scope.Repo.TableExists(name)
	default:
		return false, errors.New("execution: invalid schema transaction")
	}
}

// migrateExecutionSchema verifies redundant v1 mirrors before removing them.
// The enclosing SQLite transaction keeps every original row on any failure.
func migrateExecutionSchema(tx *sql.Tx) error {
	exists, err := tableExists(tx, "exec_schema")
	if err != nil {
		return err
	}
	if exists {
		var version int
		if err := tx.QueryRow("SELECT max(version) FROM exec_schema").Scan(&version); err != nil {
			return err
		}
		if version < 1 || version > schemaVersion {
			return errors.New("execution: unsupported ledger schema version")
		}
		if err := ensureEventOrderColumn(tx); err != nil {
			return err
		}
		if version == 1 {
			for _, check := range []struct{ name, query string }{
				{"exec_outbox", "SELECT count(*) FROM exec_outbox b LEFT JOIN exec_order o ON o.account=b.account AND o.id=b.order_id WHERE o.id IS NULL OR b.state<>o.state"},
				{"exec_fill", "SELECT count(*) FROM exec_fill f LEFT JOIN exec_event e ON e.account=f.account AND e.id=f.event_id LEFT JOIN exec_order o ON o.account=f.account AND o.id=f.order_id WHERE e.id IS NULL OR o.id IS NULL OR e.kind<>'ExchangeFill'"},
			} {
				present, err := tableExists(tx, check.name)
				if err != nil {
					return err
				}
				if !present {
					continue
				}
				var missing int
				if err := tx.QueryRow(check.query).Scan(&missing); err != nil {
					return err
				}
				if missing != 0 {
					return fmt.Errorf("execution: unverified %s mirror records", check.name)
				}
			}
			if err := verifyLegacyFillMirrors(tx); err != nil {
				return err
			}
			for _, name := range []string{"exec_fill", "exec_outbox"} {
				if _, err := tx.Exec("DROP TABLE IF EXISTS " + name); err != nil {
					return err
				}
			}
		}
		if version < 3 {
			if err := migrateOrderAttempts(tx); err != nil {
				return err
			}
		}
		if version < 4 {
			if err := migrateCheckpoints(tx); err != nil {
				return err
			}
		}
		if version < 5 {
			if err := migrateCompactPayloads(tx); err != nil {
				return err
			}
		}
		if version < 6 {
			if err := migrateOrderStates(tx); err != nil {
				return err
			}
		}
		if version < schemaVersion {
			if _, err := tx.Exec("DELETE FROM exec_schema; INSERT INTO exec_schema VALUES(" + strconv.Itoa(schemaVersion) + ")"); err != nil {
				return err
			}
		}
	}
	_, err = tx.Exec(executionSchema)
	return err
}

func verifyLegacyFillMirrors(tx *sql.Tx) error {
	present, err := tableExists(tx, "exec_fill")
	if err != nil || !present {
		return err
	}
	rows, err := tx.Query("SELECT f.account,f.event_id,f.order_id,f.steps,f.fee,e.payload FROM exec_fill f JOIN exec_event e ON e.account=f.account AND e.id=f.event_id")
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var account, eventID, orderID, feeBody, body string
		var steps int64
		if err := rows.Scan(&account, &eventID, &orderID, &steps, &feeBody, &body); err != nil {
			return err
		}
		report, err := decodeFillReport(body)
		if err != nil {
			return err
		}
		fee, err := dnum.NewFromString(feeBody)
		if err != nil {
			return err
		}
		if report.EventID != eventID || report.OrderID != orderID || steps < 0 || report.Steps <= 0 {
			return errors.New("execution: legacy fill identity/quantity shadow mismatch")
		}
		if !report.Cumulative && (report.Steps != steps || !report.Fee.Equal(fee)) {
			return errors.New("execution: legacy incremental fill report shadow mismatch")
		}
		// The old mirror holds normalized deltas. Cumulative raw report totals
		// cannot be compared to those deltas; the immutable account posting
		// retains the exact normalization, including zero-step fee corrections.
		postings, err := tx.Query("SELECT quantity,fee FROM exec_ledger WHERE account=? AND event_id=? AND kind IN ('RealAccountFill','RealAccountFeeCorrection')", account, eventID)
		if err != nil {
			return err
		}
		count := 0
		for postings.Next() {
			var quantity int64
			var retainedFee string
			if err := postings.Scan(&quantity, &retainedFee); err != nil {
				postings.Close()
				return err
			}
			value, err := dnum.NewFromString(retainedFee)
			if err != nil {
				postings.Close()
				return err
			}
			if quantity == -1<<63 || ledger.AbsSteps(quantity) != steps || !value.Equal(fee) || report.Cumulative && report.Steps < steps {
				postings.Close()
				return errors.New("execution: legacy normalized fill posting shadow mismatch")
			}
			count++
		}
		err = postings.Err()
		postings.Close()
		if err != nil {
			return err
		}
		if count != 1 {
			return errors.New("execution: legacy fill lacks one exact normalized account posting")
		}
	}
	return rows.Err()
}

// Copy and shadow-verify both typed namespaces before dropping either source.
// A constraint failure or conflicting destination preserves every old row and
// schema version through the caller's transaction rollback.
func migrateCheckpoints(tx *sql.Tx) error {
	if _, err := tx.Exec(checkpointSchema); err != nil {
		return err
	}
	for _, migration := range []struct{ table, copy, verify string }{
		{"exec_projection", "INSERT INTO exec_checkpoint(account,kind,strategy,name,checkpoint) SELECT account,'projection','',name,checkpoint FROM exec_projection WHERE true ON CONFLICT(account,kind,strategy,name) DO NOTHING",
			"SELECT count(*) FROM exec_projection old LEFT JOIN exec_checkpoint new ON new.account=old.account AND new.kind='projection' AND new.strategy='' AND new.name=old.name WHERE new.name IS NULL OR new.checkpoint IS NOT old.checkpoint OR new.payload IS NOT NULL"},
		{"exec_strategy_checkpoint", "INSERT INTO exec_checkpoint(account,kind,strategy,name,payload) SELECT account,'strategy',strategy,name,payload FROM exec_strategy_checkpoint WHERE true ON CONFLICT(account,kind,strategy,name) DO NOTHING",
			"SELECT count(*) FROM exec_strategy_checkpoint old LEFT JOIN exec_checkpoint new ON new.account=old.account AND new.kind='strategy' AND new.strategy=old.strategy AND new.name=old.name WHERE new.name IS NULL OR new.payload IS NOT old.payload OR new.checkpoint IS NOT NULL"},
	} {
		present, err := tableExists(tx, migration.table)
		if err != nil {
			return err
		}
		if !present {
			continue
		}
		if _, err := tx.Exec(migration.copy); err != nil {
			return fmt.Errorf("execution: migrate %s: %w", migration.table, err)
		}
		var mismatches int
		if err := tx.QueryRow(migration.verify).Scan(&mismatches); err != nil {
			return err
		}
		if mismatches != 0 {
			return fmt.Errorf("execution: checkpoint migration shadow mismatch in %s", migration.table)
		}
	}
	for _, table := range []string{"exec_projection", "exec_strategy_checkpoint"} {
		if _, err := tx.Exec("DROP TABLE IF EXISTS " + table); err != nil {
			return err
		}
	}
	return nil
}

// migrateOrderAttempts shadow-verifies every retained legacy attempt as a
// typed event before removing the table. Its original kind, generation,
// submission time and last result survive; no missing history is invented.
func migrateOrderAttempts(tx *sql.Tx) error {
	present, err := tableExists(tx, "exec_attempt")
	if err != nil || !present {
		return err
	}
	rows, err := tx.Query("SELECT account,order_id,number,kind,generation,at_ms,result FROM exec_attempt ORDER BY account,order_id,number")
	if err != nil {
		return err
	}
	type legacyAttempt struct {
		account string
		attempt ledger.OrderAttempt
	}
	var retained []legacyAttempt
	for rows.Next() {
		var record legacyAttempt
		var generation string
		if err := rows.Scan(&record.account, &record.attempt.OrderID, &record.attempt.Number, &record.attempt.Kind, &generation, &record.attempt.AtMS, &record.attempt.Result); err != nil {
			rows.Close()
			return err
		}
		record.attempt.Generation, err = strconv.ParseUint(generation, 10, 64)
		if err != nil {
			rows.Close()
			return err
		}
		record.attempt.Phase = ledger.AttemptImported
		retained = append(retained, record)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return err
	}
	boundary := &StoreTxn{ctx: context.Background()}
	for _, record := range retained {
		store := &Store{AccountID: record.account}
		boundary.Repo = newSQLRepo(boundary.ctx, tx, nil, record.account)
		order, err := store.ReadOrder(boundary.ctx, boundary, record.attempt.OrderID)
		if err != nil {
			return err
		}
		if record.attempt.Number > order.Attempt {
			return errors.New("execution: attempt exceeds order highwater")
		}
		if err := store.RecordOrderAttempt(boundary, record.attempt); err != nil {
			return err
		}
	}
	// Re-read serialized typed facts inside the same transaction before DROP.
	for _, record := range retained {
		store := &Store{AccountID: record.account}
		boundary.Repo = newSQLRepo(boundary.ctx, tx, nil, record.account)
		copied, err := store.readAttempt(boundary, record.attempt.OrderID, record.attempt.Number, ledger.AttemptImported)
		if err != nil {
			return err
		}
		if copied != record.attempt {
			return errors.New("execution: order attempt migration shadow mismatch")
		}
	}
	_, err = tx.Exec("DROP TABLE exec_attempt")
	return err
}


// ensureEventOrderColumn adds exec_event.order_id to a store created before it existed.
func ensureEventOrderColumn(tx *sql.Tx) error {
	present, err := tableExists(tx, "exec_event")
	if err != nil || !present {
		return err
	}
	var has int
	if err := tx.QueryRow("SELECT count(*) FROM pragma_table_info('exec_event') WHERE name='order_id'").Scan(&has); err != nil || has != 0 {
		return err
	}
	_, err = tx.Exec("ALTER TABLE exec_event ADD COLUMN order_id TEXT NOT NULL DEFAULT ''")
	return err
}


// migrateCompactPayloads rewrites the JSON order definitions and ExchangeFill events of a store older than
// schema 5 into the compact form (payload_codec.go) and fills exec_event.order_id of the fills. It runs inside
// the schema transaction, so a crash leaves the old store untouched. A row is rewritten only when decoding the
// compact form reproduces the original document exactly (for events: byte for byte, so archives and readers
// see the same JSON); a row that does not round-trip stays JSON, which every reader still understands.
func migrateCompactPayloads(tx *sql.Tx) error {
	if _, err := tx.Exec("UPDATE exec_event SET order_id=json_extract(payload,'$.OrderID') WHERE kind='ExchangeFill' AND order_id='' AND json_valid(payload)"); err != nil {
		return err
	}
	if err := migrationRewriter(tx, "SELECT account,id,payload FROM exec_order WHERE typeof(payload)='text' AND (account,id)>(?,?) ORDER BY account,id LIMIT ?", "UPDATE exec_order SET payload=? WHERE account=? AND id=?",
		func(_, _, payload string) (string, bool, error) {
			order, err := decodeOrderIntent(payload)
			if err != nil {
				return "", false, nil
			}
			compact, err := encodeOrderIntent(order)
			if err != nil {
				return "", false, nil
			}
			back, err := decodeOrderIntent(compact)
			if err != nil {
				return "", false, nil
			}
			want, _ := json.Marshal(order)
			have, _ := json.Marshal(back)
			return compact, string(want) == string(have), nil
		}); err != nil {
		return err
	}
	return migrationRewriter(tx, "SELECT account,id,payload FROM exec_event WHERE kind='ExchangeFill' AND typeof(payload)='text' AND (account,id)>(?,?) ORDER BY account,id LIMIT ?", "UPDATE exec_event SET payload=? WHERE account=? AND id=?",
		func(_, _, payload string) (string, bool, error) {
			report, err := decodeFillReport(payload)
			if err != nil {
				return "", false, nil
			}
			compact := encodeFillReport(report)
			document, err := EventJSON("ExchangeFill", []byte(compact))
			return compact, err == nil && string(document) == payload, nil
		})
}


// migrationRewriter pages through the rows of one query (keyed by account,id; the query takes the keyset
// cursor and a page size) and rewrites those fn accepts with update (payload, account, id). Rows that do not
// qualify stay untouched.
func migrationRewriter(tx *sql.Tx, query, update string, fn func(account, id, payload string) (string, bool, error)) error {
	type rewrite struct{ account, id, payload string }
	var after [2]string
	for {
		rows, err := tx.Query(query, after[0], after[1], migrationPage)
		if err != nil {
			return err
		}
		var batch []rewrite
		var last [2]string
		for rows.Next() {
			var account, id, payload string
			if err := rows.Scan(&account, &id, &payload); err != nil {
				rows.Close()
				return err
			}
			last = [2]string{account, id}
			if next, ok, err := fn(account, id, payload); err != nil {
				rows.Close()
				return err
			} else if ok {
				batch = append(batch, rewrite{account, id, next})
			}
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return err
		}
		for _, r := range batch {
			if _, err := tx.Exec(update, []byte(r.payload), r.account, r.id); err != nil {
				return err
			}
		}
		if last == ([2]string{}) {
			return nil
		}
		after = last
	}
}

// migrateOrderStates rewrites the JSON OrderState events of a store older than schema 6 into the compact form
// and fills exec_event.order_id of every OrderState event (the order lifecycle reads it instead of the JSON
// payload). Like migrateCompactPayloads it runs inside the schema transaction and rewrites a row only when the
// compact form renders back to the original document byte for byte; any other row stays JSON.
func migrateOrderStates(tx *sql.Tx) error {
	if _, err := tx.Exec("UPDATE exec_event SET order_id=json_extract(payload,'$.OrderID') WHERE kind='OrderState' AND order_id='' AND typeof(payload)='text' AND json_valid(payload)"); err != nil {
		return err
	}
	return migrationRewriter(tx, "SELECT account,id,payload FROM exec_event WHERE kind='OrderState' AND typeof(payload)='text' AND (account,id)>(?,?) ORDER BY account,id LIMIT ?",
		"UPDATE exec_event SET payload=? WHERE account=? AND id=?",
		func(_, _, payload string) (string, bool, error) {
			state, err := decodeOrderState(payload)
			if err != nil {
				return "", false, nil
			}
			compact := encodeOrderState(state)
			document, err := EventJSON("OrderState", []byte(compact))
			return compact, err == nil && string(document) == payload, nil
		})
}

// migrationPage bounds the rows one schema-migration read pages through.
const migrationPage = 500
