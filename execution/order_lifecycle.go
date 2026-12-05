package execution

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

	"github.com/shopspring/decimal"
)

const OrderLifecycleTimeout = time.Second
const orderLifecycleLimit = 512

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
	Strategy StrategyID
	Lot      VirtualLotID
	// OrderID is the open facade ID. An archive row has its own database ID.
	OrderID                         int64
	StrategyName, Symbol, TimeFrame string
	Short                           bool
}

// LifecycleReadPath is immutable and can be read without borrowing the owner.
// Memory-backed accounts have no SQLite ledger.
func (b *SharedAccountBorrow) LifecycleReadPath() string {
	if b == nil || b.service == nil || b.service.opts.Memory {
		return ""
	}
	return filepath.Clean(b.service.opts.StorePath)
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
          WHERE a.account=e.account AND a.order_id=json_extract(e.payload,'$.OrderID')
            AND a.strategy=?2 AND a.lot=?3)
       END
FROM exec_event e
WHERE e.account=?1 AND e.checkpoint>0 AND (
  (e.kind='StrategyAccepted' AND json_extract(e.payload,'$.Strategy')=?2 AND json_extract(e.payload,'$.Lot')=?3)
  OR (e.kind IN ('OrderAttempt','OrderState') AND EXISTS (
    SELECT 1 FROM exec_allocation a
    WHERE a.account=e.account AND a.order_id=json_extract(e.payload,'$.OrderID')
      AND a.strategy=?2 AND a.lot=?3))
  OR (e.kind IN ('ExchangeFill','InternalFill') AND EXISTS (
    SELECT 1 FROM exec_ledger l
    WHERE l.account=e.account AND l.event_id=e.id AND l.kind=e.kind
      AND l.strategy=?2 AND l.lot=?3 AND l.quantity<>0))
)
ORDER BY e.checkpoint LIMIT ?4`

// ReadOrderLifecycle uses a request-scoped SQLite connection and one snapshot
// for identity checks and facts. It never opens an execution Store.
func ReadOrderLifecycle(ctx context.Context, path string, account AccountKey, key OrderLifecycleKey) (OrderLifecycle, error) {
	var result OrderLifecycle
	if !filepath.IsAbs(path) || account.Validate() != nil || !canonicalID(string(key.Strategy)) || !canonicalID(string(key.Lot)) {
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
	var meta TimeSeriesMetadata
	if err := json.Unmarshal([]byte(body), &meta); err != nil {
		return result, err
	}
	if key.OrderID > 0 && meta.OrderID != key.OrderID || meta.StrategyName != key.StrategyName ||
		meta.Symbol != key.Symbol || meta.TimeFrame != key.TimeFrame || meta.Short != key.Short {
		return result, ErrOrderLifecycleUnavailable
	}

	var lot VirtualLot
	err = tx.QueryRowContext(ctx, "SELECT payload FROM exec_lot WHERE account=? AND strategy=? AND id=?",
		accountID, key.Strategy, key.Lot).Scan(&body)
	if err == nil {
		if err := json.Unmarshal([]byte(body), &lot); err != nil {
			return result, err
		}
	} else if !errors.Is(err, sql.ErrNoRows) {
		return result, err
	}
	rows, err := tx.QueryContext(ctx, orderLifecycleFacts, accountID, key.Strategy, key.Lot, orderLifecycleLimit+1)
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

func (result *OrderLifecycle) fold(rows *sql.Rows, key OrderLifecycleKey, instrument Instrument) error {
	orderSide := make(map[string]string)
	stateSeen := make(map[string]RealOrderState)
	confirmed := make(map[string]bool)
	orderFilled := make(map[string]int64)
	var openSteps int64
	for n := 0; rows.Next(); n++ {
		if n == orderLifecycleLimit {
			return ErrOrderLifecycleLimit
		}
		var kind string
		var body []byte
		var delta, capacity sql.NullInt64
		if err := rows.Scan(&kind, &body, &delta, &capacity); err != nil {
			return err
		}
		var event OrderLifecycleEvent
		switch kind {
		case "StrategyAccepted":
			var fact StrategyAcceptedEvent
			if err := json.Unmarshal(body, &fact); err != nil {
				return err
			}
			switch fact.Rejected {
			case OCOSimultaneousReason, OCOFilledSiblingReason:
				event = OrderLifecycleEvent{Stage: "canceled", Side: "enter", Tag: fact.Rejected, Time: lifecycleTime(fact.AtMS)}
			case "":
				event = OrderLifecycleEvent{Stage: "accepted", Time: lifecycleTime(fact.AtMS)}
			default:
				continue
			}
		case "OrderAttempt":
			var fact OrderAttempt
			if err := json.Unmarshal(body, &fact); err != nil {
				return err
			}
			switch {
			case fact.Kind == SubmitAttempt && (fact.Phase == AttemptStarted || fact.Phase == AttemptImported):
				event.Stage = "submitted"
			case fact.Kind == CancelAttempt && fact.Phase == AttemptStarted:
				event.Stage = "cancelRequested"
			default:
				continue
			}
			event.OrderID, event.Time = fact.OrderID, lifecycleTime(fact.AtMS)
		case "OrderState":
			var fact OrderStateEvent
			if err := json.Unmarshal(body, &fact); err != nil {
				return err
			}
			for _, allocation := range fact.Allocations {
				if allocation.Strategy == key.Strategy && allocation.Lot == key.Lot {
					orderSide[fact.OrderID] = lifecycleSide(key.Short, allocation.Side == Sell)
					break
				}
			}
			prior := stateSeen[fact.OrderID]
			stateSeen[fact.OrderID] = fact.State
			event.OrderID = fact.OrderID
			switch {
			case fact.State == OrderCanceled && prior != OrderCanceled:
				event.Stage = "canceled"
			case !confirmed[fact.OrderID] && (fact.State == OrderAcknowledged ||
				fact.ExchangeID != "" && (fact.State == OrderPartial || fact.State == OrderFilled)):
				event.Stage = "confirmed"
				confirmed[fact.OrderID] = true
			default:
				continue
			}
		case "ExchangeFill", "InternalFill":
			if delta.Int64 == 0 {
				continue
			}
			event.Side = lifecycleSide(key.Short, delta.Int64 < 0)
			steps := absSteps(delta.Int64)
			event.Quantity = lifecycleNumber(instrument.QuantityStep.Mul(decimal.NewFromInt(steps)))
			event.Stage = "fill"
			var atMS int64
			if kind == "ExchangeFill" {
				var fact FillReport
				if err := json.Unmarshal(body, &fact); err != nil {
					return err
				}
				event.OrderID, atMS = fact.OrderID, fact.AtMS
				orderFilled[fact.OrderID] += steps
				if capacity.Valid && orderFilled[fact.OrderID] < capacity.Int64 {
					event.Stage = "partialFill"
				}
				// A cumulative report price can be the lifetime average.
				if !fact.Cumulative {
					event.Prices = lifecyclePrice(fact.Price)
				}
			} else {
				var fact InternalMatch
				if err := json.Unmarshal(body, &fact); err != nil {
					return err
				}
				atMS = fact.AtMS
				if instrument.PriceTick.IsPositive() {
					mid := fact.Quote.Bid.Add(fact.Quote.Ask).Div(decimal.NewFromInt(2))
					ticks, _ := mid.QuoRem(instrument.PriceTick, 0)
					event.Prices = lifecyclePrice(ticks.Mul(instrument.PriceTick))
				}
			}
			event.Time = lifecycleTime(atMS)
			if event.Side == "enter" {
				openSteps += steps
				if atMS > 0 && (result.EntryFillMS == 0 || atMS < result.EntryFillMS) {
					result.EntryFillMS = atMS
				}
			} else {
				openSteps -= steps
				if openSteps > 0 {
					event.Stage = "partialFill"
				}
				if atMS > result.ExitFillMS {
					result.ExitFillMS = atMS
				}
			}
		}
		result.Events = append(result.Events, event)
	}
	for i := range result.Events {
		event := &result.Events[i]
		if event.Side == "" {
			event.Side = orderSide[event.OrderID]
		}
	}
	return rows.Err()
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

func lifecycleNumber(value decimal.Decimal) float64 {
	number := value.InexactFloat64()
	if number <= 0 || math.IsInf(number, 0) || math.IsNaN(number) {
		return 0
	}
	return number
}

func lifecyclePrice(value decimal.Decimal) []float64 {
	if price := lifecycleNumber(value); price > 0 {
		return []float64{price}
	}
	return nil
}
