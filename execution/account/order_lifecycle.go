package account

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/url"
	"path/filepath"
	"time"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
)

const OrderLifecycleTimeout = time.Second

const OrderLifecycleLimit = 512

var (
	ErrOrderLifecycleUnavailable = errors.New("execution: order lifecycle unavailable")
	ErrOrderLifecycleLimit       = errors.New("execution: order lifecycle exceeds fact limit")
)

type OrderLifecycleEvent struct {
	Stage    string    `json:"stage"`
	Side     string    `json:"side,omitempty"`
	Time     *int64    `json:"time"`
	Tag      string    `json:"tag,omitempty"`
	OrderID  string    `json:"orderId,omitempty"`
	Quantity float64   `json:"quantity,omitempty"`
	Prices   []float64 `json:"prices,omitempty"`
}

type OrderLifecycle struct {
	Events      []OrderLifecycleEvent `json:"events"`
	EntryFillMS int64                 `json:"entry_fill_ms,omitempty"`
	ExitFillMS  int64                 `json:"exit_fill_ms,omitempty"`
}

type OrderLifecycleKey struct {
	Strategy ledger.StrategyID
	Lot      ledger.VirtualLotID
	// OrderID is the open facade ID. An archive row has its own database ID.
	OrderID                         int64
	StrategyName, Symbol, TimeFrame string
	Short                           bool
}

// LifecycleReadPath is immutable and can be read without borrowing the owner.
// Memory-backed accounts have no SQLite ledger.
func (b *SharedAccountBorrow) LifecycleReadPath() string {
	if b == nil || b.service == nil || b.service.Opts.Memory {
		return ""
	}
	return filepath.Clean(b.service.Opts.StorePath)
}

// The ledger has no lot index for command and order facts. Use the existing
// account/checkpoint index, probing allocations and postings by identity.
const orderLifecycleFacts = `
SELECT e.kind, e.payload,
       CASE WHEN e.kind IN ('ExchangeFill','InternalFill') THEN
         (SELECT sum(l.quantity) FROM exec_ledger l
          WHERE l.account=e.account AND l.event_id=e.id
            AND l.kind=e.kind AND l.strategy=?2 AND l.lot=?3)
       END,
       CASE WHEN e.kind='ExchangeFill' THEN
         (SELECT sum(a.steps) FROM exec_allocation a
          WHERE a.account=e.account AND a.order_id=e.order_id
            AND a.strategy=?2 AND a.lot=?3)
       END
FROM exec_event e
WHERE e.account=?1 AND e.checkpoint>0 AND (
  (e.kind='StrategyAccepted' AND json_extract(e.payload,'$.Strategy')=?2 AND json_extract(e.payload,'$.Lot')=?3)
  OR (e.kind IN ('OrderAttempt','OrderState') AND EXISTS (
    SELECT 1 FROM exec_allocation a
    WHERE a.account=e.account AND a.order_id=CASE e.kind WHEN 'OrderState' THEN e.order_id ELSE json_extract(e.payload,'$.OrderID') END
      AND a.strategy=?2 AND a.lot=?3))
  OR (e.kind IN ('ExchangeFill','InternalFill') AND EXISTS (
    SELECT 1 FROM exec_ledger l
    WHERE l.account=e.account AND l.event_id=e.id AND l.kind=e.kind
      AND l.strategy=?2 AND l.lot=?3 AND l.quantity<>0))
)
ORDER BY e.checkpoint LIMIT ?4`

// ReadOrderLifecycle uses a request-scoped SQLite connection and one snapshot
// for identity checks and facts. It never opens an execution Store.
func ReadOrderLifecycle(ctx context.Context, path string, account ledger.AccountKey, key OrderLifecycleKey) (OrderLifecycle, error) {
	var result OrderLifecycle
	if !filepath.IsAbs(path) || account.Validate() != nil || !ledger.CanonicalID(string(key.Strategy)) || !ledger.CanonicalID(string(key.Lot)) {
		return result, ErrOrderLifecycleUnavailable
	}
	ctx, cancel := context.WithTimeout(ctx, OrderLifecycleTimeout)
	defer cancel()
	dbPath := filepath.ToSlash(path)
	if dbPath[0] != '/' {
		dbPath = "/" + dbPath
	}
	dsn := (&url.URL{Scheme: "file", Path: dbPath, RawQuery: "mode=ro"}).String()
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return result, err
	}
	defer db.Close()
	tx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return result, err
	}
	defer tx.Rollback()

	keyJSON, err := json.Marshal(account)
	if err != nil {
		return result, err
	}
	accountID := fmt.Sprintf("%x", sha256.Sum256(keyJSON))
	var body string
	err = tx.QueryRowContext(ctx, `
SELECT c.payload FROM exec_checkpoint c JOIN exec_account a ON a.account=c.account
WHERE c.account=? AND a.key_json=? AND c.kind='strategy' AND c.strategy=? AND c.name=?`,
		accountID, string(keyJSON), key.Strategy, TimeSeriesMetadataName(key.Lot)).Scan(&body)
	if errors.Is(err, sql.ErrNoRows) {
		return result, ErrOrderLifecycleUnavailable
	}
	if err != nil {
		return result, err
	}
	var meta store.TimeSeriesMetadata
	if err := json.Unmarshal([]byte(body), &meta); err != nil {
		return result, err
	}
	if key.OrderID > 0 && meta.OrderID != key.OrderID || meta.StrategyName != key.StrategyName ||
		meta.Symbol != key.Symbol || meta.TimeFrame != key.TimeFrame || meta.Short != key.Short {
		return result, ErrOrderLifecycleUnavailable
	}

	var lot ledger.VirtualLot
	err = tx.QueryRowContext(ctx, "SELECT payload FROM exec_lot WHERE account=? AND strategy=? AND id=?",
		accountID, key.Strategy, key.Lot).Scan(&body)
	if err == nil {
		if err := json.Unmarshal([]byte(body), &lot); err != nil {
			return result, err
		}
	} else if !errors.Is(err, sql.ErrNoRows) {
		return result, err
	}
	rows, err := tx.QueryContext(ctx, orderLifecycleFacts, accountID, key.Strategy, key.Lot, OrderLifecycleLimit+1)
	if err != nil {
		return result, err
	}
	defer rows.Close()
	result.Events = make([]OrderLifecycleEvent, 0)
	if err := result.fold(rows, key, lot.Instrument); err != nil {
		return OrderLifecycle{}, err
	}
	return result, nil
}

// decodeOrderStateFact reads an OrderState event payload in either stored form.
func decodeOrderStateFact(body []byte) (store.OrderStateEvent, error) {
	var fact store.OrderStateEvent
	document, err := store.EventJSON("OrderState", body)
	if err != nil {
		return fact, err
	}
	err = json.Unmarshal(document, &fact)
	return fact, err
}

func (result *OrderLifecycle) fold(rows *sql.Rows, key OrderLifecycleKey, instrument ledger.Instrument) error {
	f := lifecycleFold{
		result: result, key: key, instrument: instrument,
		orderSide:   make(map[string]string),
		stateSeen:   make(map[string]ledger.RealOrderState),
		confirmed:   make(map[string]bool),
		orderFilled: make(map[string]int64),
	}
	for n := 0; rows.Next(); n++ {
		if n == OrderLifecycleLimit {
			return ErrOrderLifecycleLimit
		}
		var kind string
		var body []byte
		var delta, capacity sql.NullInt64
		if err := rows.Scan(&kind, &body, &delta, &capacity); err != nil {
			return err
		}
		event, keep, err := f.event(kind, body, delta, capacity)
		if err != nil {
			return err
		}
		if keep {
			result.Events = append(result.Events, event)
		}
	}
	for i := range result.Events {
		event := &result.Events[i]
		if event.Side == "" {
			event.Side = f.orderSide[event.OrderID]
		}
	}
	return rows.Err()
}

// lifecycleFold is the running state of one lifecycle read: the per-order facts the later rows depend on and
// the open quantity of the lot.
type lifecycleFold struct {
	result      *OrderLifecycle
	key         OrderLifecycleKey
	instrument  ledger.Instrument
	orderSide   map[string]string
	stateSeen   map[string]ledger.RealOrderState
	confirmed   map[string]bool
	orderFilled map[string]int64
	openSteps   int64
}

// event folds one fact row; keep is false for a fact that is no lifecycle stage.
func (f *lifecycleFold) event(kind string, body []byte, delta, capacity sql.NullInt64) (event OrderLifecycleEvent, keep bool, err error) {
	switch kind {
	case "StrategyAccepted":
		return f.accepted(body)
	case "OrderAttempt":
		return f.attempt(body)
	case "OrderState":
		return f.orderState(body)
	case "ExchangeFill", "InternalFill":
		return f.fill(kind, body, delta, capacity)
	}
	return OrderLifecycleEvent{}, true, nil
}

func (f *lifecycleFold) accepted(body []byte) (OrderLifecycleEvent, bool, error) {
	var fact store.StrategyAcceptedEvent
	if err := json.Unmarshal(body, &fact); err != nil {
		return OrderLifecycleEvent{}, false, err
	}
	switch fact.Rejected {
	case OCOSimultaneousReason, OCOFilledSiblingReason:
		return OrderLifecycleEvent{Stage: "canceled", Side: "enter", Tag: fact.Rejected, Time: lifecycleTime(fact.AtMS)}, true, nil
	case "":
		return OrderLifecycleEvent{Stage: "accepted", Time: lifecycleTime(fact.AtMS)}, true, nil
	}
	return OrderLifecycleEvent{}, false, nil
}

func (f *lifecycleFold) attempt(body []byte) (event OrderLifecycleEvent, keep bool, err error) {
	var fact ledger.OrderAttempt
	if err := json.Unmarshal(body, &fact); err != nil {
		return event, false, err
	}
	switch {
	case fact.Kind == ledger.SubmitAttempt && (fact.Phase == ledger.AttemptStarted || fact.Phase == ledger.AttemptImported):
		event.Stage = "submitted"
	case fact.Kind == ledger.CancelAttempt && fact.Phase == ledger.AttemptStarted:
		event.Stage = "cancelRequested"
	default:
		return event, false, nil
	}
	event.OrderID, event.Time = fact.OrderID, lifecycleTime(fact.AtMS)
	return event, true, nil
}

func (f *lifecycleFold) orderState(body []byte) (event OrderLifecycleEvent, keep bool, err error) {
	fact, err := decodeOrderStateFact(body)
	if err != nil {
		return event, false, err
	}
	for _, allocation := range fact.Allocations {
		if allocation.Strategy == f.key.Strategy && allocation.Lot == f.key.Lot {
			f.orderSide[fact.OrderID] = lifecycleSide(f.key.Short, allocation.Side == ledger.Sell)
			break
		}
	}
	prior := f.stateSeen[fact.OrderID]
	f.stateSeen[fact.OrderID] = fact.State
	event.OrderID = fact.OrderID
	switch {
	case fact.State == ledger.OrderCanceled && prior != ledger.OrderCanceled:
		event.Stage = "canceled"
	case !f.confirmed[fact.OrderID] && (fact.State == ledger.OrderAcknowledged ||
		fact.ExchangeID != "" && (fact.State == ledger.OrderPartial || fact.State == ledger.OrderFilled)):
		event.Stage = "confirmed"
		f.confirmed[fact.OrderID] = true
	default:
		return event, false, nil
	}
	return event, true, nil
}

func (f *lifecycleFold) fill(kind string, body []byte, delta, capacity sql.NullInt64) (event OrderLifecycleEvent, keep bool, err error) {
	if delta.Int64 == 0 {
		return event, false, nil
	}
	event.Side = lifecycleSide(f.key.Short, delta.Int64 < 0)
	steps := ledger.AbsSteps(delta.Int64)
	event.Quantity = lifecycleNumber(f.instrument.QuantityStep.Mul(dnum.NewFromInt(steps)))
	event.Stage = "fill"
	var atMS int64
	if kind == "ExchangeFill" {
		atMS, err = f.exchangeFill(&event, kind, body, steps, capacity)
	} else {
		atMS, err = f.internalFill(&event, body)
	}
	if err != nil {
		return event, false, err
	}
	event.Time = lifecycleTime(atMS)
	f.applyOpenSteps(&event, steps, atMS)
	return event, true, nil
}

func (f *lifecycleFold) exchangeFill(event *OrderLifecycleEvent, kind string, body []byte, steps int64, capacity sql.NullInt64) (int64, error) {
	var fact ledger.FillReport
	document, err := store.EventJSON(kind, body)
	if err != nil {
		return 0, err
	}
	if err := json.Unmarshal(document, &fact); err != nil {
		return 0, err
	}
	event.OrderID = fact.OrderID
	f.orderFilled[fact.OrderID] += steps
	if capacity.Valid && f.orderFilled[fact.OrderID] < capacity.Int64 {
		event.Stage = "partialFill"
	}
	// A cumulative report price can be the lifetime average.
	if !fact.Cumulative {
		event.Prices = lifecyclePrice(fact.Price)
	}
	return fact.AtMS, nil
}

func (f *lifecycleFold) internalFill(event *OrderLifecycleEvent, body []byte) (int64, error) {
	var fact ledger.InternalMatch
	if err := json.Unmarshal(body, &fact); err != nil {
		return 0, err
	}
	if f.instrument.PriceTick.IsPositive() {
		mid := fact.Quote.Bid.Add(fact.Quote.Ask).Div(dnum.NewFromInt(2))
		ticks, _ := mid.QuoRem(f.instrument.PriceTick, 0)
		event.Prices = lifecyclePrice(ticks.Mul(f.instrument.PriceTick))
	}
	return fact.AtMS, nil
}

// applyOpenSteps moves the open quantity by the fill and records the first entry / last exit fill times.
func (f *lifecycleFold) applyOpenSteps(event *OrderLifecycleEvent, steps, atMS int64) {
	if event.Side == "enter" {
		f.openSteps += steps
		if atMS > 0 && (f.result.EntryFillMS == 0 || atMS < f.result.EntryFillMS) {
			f.result.EntryFillMS = atMS
		}
		return
	}
	f.openSteps -= steps
	if f.openSteps > 0 {
		event.Stage = "partialFill"
	}
	if atMS > f.result.ExitFillMS {
		f.result.ExitFillMS = atMS
	}
}

func lifecycleSide(short, sell bool) string {
	if short == sell {
		return "enter"
	}
	return "exit"
}

func lifecycleTime(ms int64) *int64 {
	if ms <= 0 {
		return nil
	}
	return &ms
}

func lifecycleNumber(value dnum.Dec) float64 {
	number := value.InexactFloat64()
	if number <= 0 || math.IsInf(number, 0) || math.IsNaN(number) {
		return 0
	}
	return number
}

func lifecyclePrice(value dnum.Dec) []float64 {
	if price := lifecycleNumber(value); price > 0 {
		return []float64{price}
	}
	return nil
}
