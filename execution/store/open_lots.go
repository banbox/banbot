package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io/fs"
	"net/url"
	"os"
	"path/filepath"
	"strings"

	"github.com/banbox/banbot/execution/ledger"
)

// ReadOpenLots counts the lots with a position in the ledger file at path without opening the account: 0 when
// there is no ledger.
func ReadOpenLots(ctx context.Context, path string) (int, error) {
	if _, err := os.Stat(path); errors.Is(err, fs.ErrNotExist) {
		return 0, nil
	} else if err != nil {
		return 0, err
	}
	db, err := openReadOnly(path)
	if err != nil {
		return 0, err
	}
	defer db.Close()
	var count int
	err = db.QueryRowContext(ctx, "SELECT count(*) FROM sqlite_master WHERE type='table' AND name='exec_lot'").Scan(&count)
	if err == nil && count > 0 {
		err = db.QueryRowContext(ctx, "SELECT count(*) FROM exec_lot WHERE quantity<>0").Scan(&count)
	}
	if err != nil {
		return 0, fmt.Errorf("execution: read open lots of %s: %w", path, err)
	}
	return count, nil
}

func openReadOnly(path string) (*sql.DB, error) {
	dbPath := filepath.ToSlash(filepath.Clean(path))
	if !strings.HasPrefix(dbPath, "/") {
		dbPath = "/" + dbPath
	}
	dsn := (&url.URL{Scheme: "file", Path: dbPath, RawQuery: url.Values{"mode": {"ro"}, "_pragma": {"busy_timeout(10000)"}}.Encode()}).String()
	return sql.Open("sqlite", dsn)
}

// ReadHoldings lists, without opening the account, the lots with a position and the orders that may be on the
// venue (sent and not ended) in the ledger file at path: nothing for a file without the account tables.
func ReadHoldings(ctx context.Context, path string) (lots []ledger.VirtualLot, orders []ledger.StoredOrder, err error) {
	db, err := openReadOnly(path)
	if err != nil {
		return nil, nil, err
	}
	defer db.Close()
	var tables int
	if err = db.QueryRowContext(ctx, "SELECT count(*) FROM sqlite_master WHERE type='table' AND name IN ('exec_lot','exec_order')").Scan(&tables); err != nil || tables < 2 {
		return nil, nil, err
	}
	rows, err := db.QueryContext(ctx, "SELECT payload FROM exec_lot WHERE quantity<>0 ORDER BY strategy,id")
	if err != nil {
		return nil, nil, err
	}
	var bodies []string
	for rows.Next() {
		var body string
		if err = rows.Scan(&body); err != nil {
			break
		}
		bodies = append(bodies, body)
	}
	if err = errors.Join(err, rows.Err(), rows.Close()); err != nil {
		return nil, nil, err
	}
	if lots, err = decodeLots(bodies, nil); err != nil {
		return nil, nil, err
	}
	rows, err = db.QueryContext(ctx, "SELECT payload,state,exchange_id,filled FROM exec_order WHERE state NOT IN ('Prepared','Filled','Canceled','Rejected') ORDER BY id")
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var body, state string
		var order ledger.StoredOrder
		if err = rows.Scan(&body, &state, &order.ExchangeID, &order.FilledSteps); err != nil {
			return nil, nil, err
		}
		if order.Intent, err = decodeOrderIntent(body); err != nil {
			return nil, nil, err
		}
		order.State = ledger.RealOrderState(state)
		orders = append(orders, order)
	}
	return lots, orders, rows.Err()
}
