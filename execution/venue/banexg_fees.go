package venue

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	storepkg "github.com/banbox/banbot/execution/store"
	exgvenue "github.com/banbox/banbot/exg/venue"
	"github.com/banbox/banexg"
)

// Some venues state no fee on an order: it arrives only on the fills (banexg MyTradesFetcher). Such an order is
// booked at once with the fee reported so far, so that it never stays in an unknown state for want of a fee, and
// is listed here; CompleteFees reads its fills later and the ledger books the difference (a cumulative report
// without new quantity is a fee correction).
const (
	feeCheckpointOwner = "account-risk"
	feeCheckpointName  = "pending-fees-v1"

	feeRetryFirst = 30 * time.Second
	feeRetryMax   = time.Hour
	feeBatch      = 5
	// feeGrace is how long after a fill a listed fee explains any cash difference (the account waits, unready).
	feeGrace = 15 * time.Minute
	// feeLateWait is how long after a fill an unread fee of a venue that states fees late (lateFeeRates) still
	// explains a shortfall of at most its highest fee: the account keeps running and books the fee when stated.
	feeLateWait = 7 * 24 * time.Hour
	// feeWindowMS is the longest fill range one request asks for (venues bound it, KuCoin to 7 days).
	feeWindowMS = int64(7 * 24 * time.Hour / time.Millisecond)
)

// lateFeeRates are the venues whose contract orders state no fee until it shows on the fills, with the highest
// documented futures fee rate of each (the base-tier taker rate; higher VIP tiers pay less). A market that states
// a higher rate of its own uses that. No other venue or market gets an allowance.
var lateFeeRates = map[string]float64{"gate": 0.00075, "kucoin": 0.0006}

// feeNow is the wall clock: fills are asked for, retried and aged in real time (real accounts only).
func feeNow() time.Time { return time.Now() }

type pendingFee struct {
	ExchangeID string `json:"exchange_id"`
	SinceMS    int64  `json:"since_ms"`
	ListedMS   int64  `json:"listed_ms"` // when the listed quantity last grew
	// Filled is the venue's filled amount when listed; BookedSteps the quantity whose fee is booked.
	Filled      float64 `json:"filled,omitempty"`
	BookedSteps int64   `json:"booked_steps,omitempty"`
}

type feeRetry struct {
	next  time.Time
	delay time.Duration
}

func (a *BanexgAdapter) pendingFees(ctx context.Context) (map[string]pendingFee, error) {
	list := map[string]pendingFee{}
	store := a.store.Load()
	if store == nil {
		return nil, errors.New("execution: banexg adapter store unbound")
	}
	body, err := store.StrategyCheckpoint(ctx, feeCheckpointOwner, feeCheckpointName)
	if errors.Is(err, sql.ErrNoRows) {
		return list, nil
	}
	if err != nil {
		return nil, err
	}
	return list, json.Unmarshal(body, &list)
}

func (a *BanexgAdapter) savePendingFees(ctx context.Context, list map[string]pendingFee) error {
	body, err := json.Marshal(list)
	if err != nil {
		return err
	}
	return a.store.Load().SaveStrategyCheckpoint(ctx, feeCheckpointOwner, feeCheckpointName, body)
}

// deferFee lists an order whose snapshot carried a fill but no fee.
func (a *BanexgAdapter) deferFee(ctx context.Context, raw *banexg.Order, order ledger.StoredOrder) error {
	a.feeMu.Lock()
	defer a.feeMu.Unlock()
	list, err := a.pendingFees(ctx)
	if err != nil {
		return err
	}
	pending, listed := list[order.Intent.ID]
	if listed && raw.Filled <= pending.Filled {
		return nil
	}
	if !listed {
		pending = pendingFee{ExchangeID: raw.ID, SinceMS: raw.Timestamp}
	}
	// a further fill restarts the wait and reads the fills at once
	pending.Filled, pending.ListedMS = raw.Filled, feeNow().UnixMilli()
	delete(a.feeRetries, order.Intent.ID)
	list[order.Intent.ID] = pending
	return a.savePendingFees(ctx, list)
}

// CompleteFees reads the fills of the listed orders and returns the fee corrections to book. An order leaves the
// list once it has ended and the ledger holds the fee of all its fills. A failed or incomplete read keeps the
// order and is retried later; errors are returned with whatever corrections were found.
func (a *BanexgAdapter) CompleteFees(ctx context.Context) ([]ledger.FillReport, error) {
	a.feeMu.Lock()
	defer a.feeMu.Unlock()
	list, err := a.pendingFees(ctx)
	if err != nil || len(list) == 0 {
		return nil, err
	}
	store := a.store.Load()
	var reports []ledger.FillReport
	var failures []error
	now, reads, changed := feeNow(), 0, false
	for _, id := range slices.Sorted(maps.Keys(list)) {
		if reads >= feeBatch || ctx.Err() != nil {
			break
		}
		if now.Before(a.feeRetries[id].next) {
			continue
		}
		order, err := store.Order(ctx, id)
		if err != nil {
			failures = append(failures, fmt.Errorf("order %s: %w", id, err))
			continue
		}
		ended := order.State == ledger.OrderFilled || order.State == ledger.OrderCanceled || order.State == ledger.OrderRejected
		if order.FilledSteps == 0 {
			if ended {
				delete(list, id)
				changed = true
			}
			continue
		}
		reads++
		charged, atMS, err := a.fillFees(ctx, order, list[id])
		fee := charged.total
		if err == nil && fee.Equal(order.ReportedFee) {
			if ended {
				delete(list, id)
				delete(a.feeRetries, id)
				changed = true
				continue
			}
			if pending := list[id]; pending.BookedSteps != order.FilledSteps {
				pending.BookedSteps = order.FilledSteps
				list[id], changed = pending, true
			}
		}
		if err != nil {
			failures = append(failures, fmt.Errorf("order %s: %w", id, err))
		} else if !fee.Equal(order.ReportedFee) {
			reports = append(reports, ledger.FillReport{EventID: "fee-" + storepkg.SnapshotHashID(list[id].ExchangeID, "/", order.FilledSteps, "/", fee),
				OrderID: id, Steps: order.FilledSteps, Price: order.Intent.Observation.Price, Cost: order.ReportedCost, Fee: fee, FeeOffCash: ledger.OffCashFee(charged.offCash),
				Cumulative: true, AuthoritativeSnapshot: true, AtMS: atMS})
			// booked now; the next pass confirms it and drops the order
			continue
		}
		// nothing to book yet: the order still works, or the read failed
		retry := a.feeRetries[id]
		retry.delay = min(max(retry.delay*2, feeRetryFirst), feeRetryMax)
		retry.next = now.Add(retry.delay)
		if a.feeRetries == nil {
			a.feeRetries = map[string]feeRetry{}
		}
		a.feeRetries[id] = retry
	}
	if changed {
		failures = append(failures, a.savePendingFees(ctx, list))
	}
	return reports, errors.Join(failures...)
}

// FeesOutstanding reports an order listed within feeGrace whose fee is not booked yet.
func (a *BanexgAdapter) FeesOutstanding(ctx context.Context) bool {
	a.feeMu.Lock()
	defer a.feeMu.Unlock()
	list, err := a.pendingFees(ctx)
	if err != nil {
		return false
	}
	for _, pending := range list {
		if feeNow().Sub(time.UnixMilli(pending.ListedMS)) < feeGrace {
			return true
		}
	}
	return false
}

// lateFeeRate is the highest fee rate a fill of symbol can carry, false where no fee arrives late.
func (a *BanexgAdapter) lateFeeRate(symbol string) (dnum.Dec, bool) {
	rate, ok := lateFeeRates[a.exchange.Info().ID]
	if !ok {
		return dnum.Zero, false
	}
	market, err := a.exchange.GetMarket(symbol)
	if err != nil || !market.Contract {
		return dnum.Zero, false
	}
	return dnum.NewFromFloat(max(rate, market.Taker, market.Maker)), true
}

// LateFees is the most the venue's cash may be below the ledger's because of fees not read yet: for each listed
// order of a late-fee venue with such a fill in the last feeLateWait, the highest fee of its filled value less
// what is booked.
func (a *BanexgAdapter) LateFees(ctx context.Context) account.LateFees {
	a.feeMu.Lock()
	defer a.feeMu.Unlock()
	out := account.LateFees{Allowance: dnum.Zero}
	list, err := a.pendingFees(ctx)
	if err != nil {
		return out
	}
	for id, pending := range list {
		if feeNow().Sub(time.UnixMilli(pending.ListedMS)) >= feeLateWait {
			continue
		}
		order, err := a.store.Load().Order(ctx, id)
		if err != nil || order.FilledSteps <= pending.BookedSteps {
			continue
		}
		entry, ok := a.byID[order.Intent.Instrument.ID]
		if !ok {
			continue
		}
		rate, late := a.lateFeeRate(entry.Symbol)
		if !late {
			continue
		}
		if bound := order.ReportedCost.Abs().Mul(rate).Sub(order.ReportedFee); bound.IsPositive() {
			out.Allowance = out.Allowance.Add(bound)
			out.Orders++
			if out.SinceMS == 0 || pending.ListedMS < out.SinceMS {
				out.SinceMS = pending.ListedMS
			}
		}
	}
	return out
}

// fillFees sums the fees of the order's fills, which must cover the whole booked quantity.
func (a *BanexgAdapter) fillFees(ctx context.Context, order ledger.StoredOrder, pending pendingFee) (settledFee, int64, error) {
	instrument := order.Intent.Instrument
	entry, ok := a.byID[instrument.ID]
	if !ok {
		return settledFee{}, 0, errors.New("execution: unmapped banexg fee instrument")
	}
	fee, steps, lastMS := settledFee{}, int64(0), int64(0)
	seen := map[string]bool{}
	nowMS := feeNow().UnixMilli()
	since := max(pending.SinceMS-int64(time.Minute/time.Millisecond), 0)
	// an order may rest for weeks before it fills: read window after window, for at most half a year
	for windows := 0; steps < order.FilledSteps && windows < 26; windows++ {
		params := a.params(ctx)
		until := nowMS
		if since > 0 {
			until = min(since+feeWindowMS, nowMS)
			params[banexg.ParamUntil] = until
		}
		var trades []*banexg.MyTrade
		err := a.invoke(ctx, func() error {
			fetcher, e := exgvenue.Require[banexg.MyTradesFetcher](a.exchange)
			if e != nil {
				return e
			}
			rows, e := fetcher.FetchMyTrades(entry.Symbol, since, 0, params)
			if e != nil {
				return e
			}
			trades = rows
			return nil
		})
		if err != nil {
			return settledFee{}, 0, err
		}
		for _, trade := range trades {
			if trade == nil || trade.Order != pending.ExchangeID || trade.ID != "" && seen[trade.ID] {
				continue
			}
			seen[trade.ID] = true
			n, err := quantitySteps(trade.Amount, instrument)
			if err != nil {
				return settledFee{}, 0, err
			}
			steps += n
			lastMS = max(lastMS, trade.Timestamp)
			// banexg leaves the fee of a free fill unset
			if trade.Fee != nil && trade.Fee.Cost != 0 {
				// a fee charged in another asset is valued at its price when charged (banexg_fee.go)
				part, err := a.settleFee(ctx, trade.Fee, instrument, trade.Timestamp)
				if err != nil {
					return settledFee{}, 0, err
				}
				fee.add(part)
			}
		}
		if since <= 0 || until >= nowMS {
			break
		}
		since = until
	}
	if steps != order.FilledSteps {
		return settledFee{}, 0, fmt.Errorf("execution: the fills read cover %d of %d filled units", steps, order.FilledSteps)
	}
	return fee, lastMS, nil
}
