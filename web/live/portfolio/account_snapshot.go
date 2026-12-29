package portfolio

import (
	exacct "github.com/banbox/banbot/execution/account"

	"context"
	"slices"
	"strings"

	acct "github.com/banbox/banbot/biz/account"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	ledgerpkg "github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/web/base"
	"github.com/banbox/banbot/web/live/common"
	"github.com/banbox/banexg/errs"
)

// Sources of an account snapshot.
const (
	// accountSourceLedger is a simulated account: the in-memory ledger of the order manager.
	accountSourceLedger = "ledger"
	// accountSourceExecution is the execution account this robot embeds: its stored ledger.
	accountSourceExecution = "execution"
	// accountSourceHub is an execution account behind a Hub: only its account snapshot is readable.
	accountSourceHub = "hub"
	// accountSourceWallet is a real account without an execution ledger: the venue's balance report.
	accountSourceWallet = "wallet"
)

// accountSnapshotPayload is the response of GET /account_snapshot (and the MCP tool get_account_snapshot): the
// per-currency cash and per-instrument positions of the account's ledger (ledger.AccountView, flattened).
//
// Source says which ledger answered. PositionsAvailable is false when the source holds no positions (the venue
// balance of a real account). BucketsKnown is false when Today / Yesterday / Sellable of the positions are not
// known (a Hub snapshot carries signed quantities only); they are then 0.
type AccountSnapshotPayload struct {
	SchemaVersion      int    `json:"schema_version"`
	Account            string `json:"account"`
	Source             string `json:"source"`
	PositionsAvailable bool   `json:"positions_available"`
	BucketsKnown       bool   `json:"buckets_known"`
	// Instruments holds the catalog facts (asset, kind, market label, venue) of the held symbols by instrument id.
	Instruments map[string]*base.SymbolView `json:"instruments,omitempty"`
	ledger.AccountView
}

// markFunc adapts a price lookup by ledger instrument id to ledger.Marks.
type markFunc func(id string) (dnum.Dec, bool)

func (f markFunc) Mark(id string) (dnum.Dec, bool) { return f(id) }

// readAccountSnapshot answers from the ledger that owns the account's money, in the order the balance
// endpoint uses: the gateway's Hub snapshot, the embedded execution account, a Hub account, the simulated
// ledger, else the venue balance of a real account.
func (h *Portfolio) readAccountSnapshot(ctx context.Context, account string) (*AccountSnapshotPayload, error) {
	payload := &AccountSnapshotPayload{SchemaVersion: common.SchemaAccountSnapshot, Account: account}
	symbols := h.DashboardInstrumentSymbols()
	localMarks := markFunc(func(id string) (dnum.Dec, bool) {
		mark := h.DashboardLocalMark(symbols, ledger.Instrument{ID: id})
		return mark, mark.IsPositive()
	})
	owner := h.DashboardLedgerBinding(false)
	switch {
	case !h.GatewayRead && owner.HasOwner():
		view, _, err := owner.AccountView(ctx, localMarks)
		if err != nil {
			return nil, errs.New(core.ErrRunTime, err)
		}
		payload.Source, payload.PositionsAvailable, payload.BucketsKnown, payload.AccountView = accountSourceExecution, true, true, view
	case h.executionBacked():
		ledger := h.ReadDashboardLedger(ctx, true)
		if ledger.Snapshot == nil {
			if ledger.SnapshotError != nil {
				return nil, errs.New(core.ErrRunTime, ledger.SnapshotError)
			}
			return nil, errs.NewMsg(core.ErrRunTime, "execution account snapshot is unavailable")
		}
		marks := ledgerpkg.MarkTable{}
		for _, pos := range ledger.Snapshot.ActualPositions {
			if pos.SignedSteps == 0 {
				continue
			}
			if ledger.Hub != nil && !h.GatewayRead {
				if q, err := ledger.Hub.VisibleQuote(ctx, ledger.Account, pos.Instrument.ID); err == nil &&
					q.Bid.IsPositive() && q.Ask.GreaterThanOrEqual(q.Bid) {
					marks[pos.Instrument.ID] = q.Bid.Add(q.Ask).Div(dnum.NewFromInt(2))
					continue
				}
			}
			if mark, ok := localMarks.Mark(pos.Instrument.ID); ok {
				marks[pos.Instrument.ID] = mark
			}
		}
		payload.Source, payload.PositionsAvailable = accountSourceHub, true
		if ledger.HasOwner() {
			payload.Source = accountSourceExecution
		}
		payload.AccountView = exacct.SnapshotAccountView(*ledger.Snapshot, marks)
		if metrics := h.DashboardMetrics(account, ledger.Snapshot); metrics.Valid {
			equity := metrics.Equity
			payload.Equity = &equity
			// the margin the account's available funds leave out, so the panel shows the same "available" as the balance
			impliedBaseMargin(&payload.AccountView, metrics.Available)
		}
	default:
		if h.UnboundAccount(account) {
			return nil, errs.NewMsg(core.ErrBadConfig, common.ErrNoAccountBinding)
		}
		wallet := h.Wallet(account)
		if wallet == nil {
			return nil, errs.NewMsg(core.ErrBadConfig, "runtime trading state is required")
		}
		if view := wallet.AccountView(); view != nil {
			payload.Source, payload.PositionsAvailable, payload.BucketsKnown, payload.AccountView = accountSourceLedger, true, true, *view
			break
		}
		if err := h.SyncWallet(wallet, false); err != nil {
			return nil, err
		}
		payload.Source, payload.AccountView = accountSourceWallet, h.walletCashView(wallet)
	}
	for i := range payload.Positions {
		if payload.Positions[i].Symbol == "" {
			payload.Positions[i].Symbol = symbols[payload.Positions[i].Instrument]
		}
	}
	payload.Instruments = h.InstrumentFacts(payload)
	return payload, nil
}

// executionBacked reports whether the account's money lives in an execution ledger (embedded or behind a Hub).
func (h *Portfolio) executionBacked() bool {
	return h.DashboardLedgerBinding(true).Mode != ""
}

// walletCashView is the cash of a real account's venue balance report, one row per coin. The report has no
// frozen / unsettled split besides the venue's "used" figure, and no positions.
func (h *Portfolio) walletCashView(wallet *acct.VenueBalances) ledger.AccountView {
	view := ledger.AccountView{Base: wallet.Base(), Cash: []ledger.CashView{}, Positions: []ledger.PositionView{}}
	for coin, item := range wallet.Items {
		total := item.Total(false)
		row := ledger.CashView{Currency: coin, Total: total, Free: item.Available, Frozen: item.Used()}
		if upol := item.Total(true) - total; upol != 0 {
			row.Unrealized = &upol
		}
		if rate, ok := wallet.RateToBase(coin); ok {
			totalBase, freeBase := total*rate, item.Available*rate
			row.Rate, row.TotalBase, row.FreeBase = &rate, &totalBase, &freeBase
		}
		view.Cash = append(view.Cash, row)
	}
	slices.SortFunc(view.Cash, func(a, b ledger.CashView) int { return strings.Compare(a.Currency, b.Currency) })
	return view
}

// balanceItems renders the cash rows of a view as the items of the balance endpoints: one item per currency
// with the keys of the legacy per-coin wallet rows (symbol, total, upol, free, used, total_fiat) plus frozen,
// unsettled, receivable and rate. total includes the open profit of margined positions (upol); free is settled
// cash less order reservations and margin; total_fiat is the total in the base currency (0 while the currency
// has no rate).
func balanceItems(view ledger.AccountView) []BalanceItem {
	items := make([]BalanceItem, 0, len(view.Cash))
	for _, c := range view.Cash {
		upol, margin := 0.0, 0.0
		if c.Unrealized != nil {
			upol = *c.Unrealized
		}
		if c.Margin != nil {
			margin = *c.Margin
		}
		free := c.Free - margin
		total := c.Total + upol
		fiat := 0.0
		if c.Rate != nil {
			fiat = total * *c.Rate
		}
		items = append(items, BalanceItem{
			Symbol: c.Currency, Total: total, Upol: upol, Free: free, Used: c.Total - free, TotalFiat: fiat,
			Frozen: &c.Frozen, Unsettled: &c.Unsettled, Receivable: &c.Receivable, Rate: c.Rate,
		})
	}
	return items
}

// BalancePayload is the reply of GET /balance (and of the wallet refresh): one item per currency and the
// account total in the base currency.
type BalancePayload struct {
	SchemaVersion int           `json:"schema_version"`
	Items         []BalanceItem `json:"items"`
	Total         float64       `json:"total"`
	// Stale tells that the account value rests on a price older than the freshness bound; PriceAtMS is the time
	// of the oldest price behind it (0 when unknown).
	Stale     bool  `json:"stale,omitempty"`
	PriceAtMS int64 `json:"price_at_ms,omitempty"`
}

// BalanceItem is the balance of one currency. Ledger-backed accounts (simulated, execution) add frozen /
// unsettled / receivable and, while the currency has a conversion rate, rate; the venue balance of a real
// account has only the six base fields.
type BalanceItem struct {
	Symbol     string   `json:"symbol"`
	Total      float64  `json:"total"`
	Upol       float64  `json:"upol"`
	Free       float64  `json:"free"`
	Used       float64  `json:"used"`
	TotalFiat  float64  `json:"total_fiat"`
	Frozen     *float64 `json:"frozen,omitempty"`
	Unsettled  *float64 `json:"unsettled,omitempty"`
	Receivable *float64 `json:"receivable,omitempty"`
	Rate       *float64 `json:"rate,omitempty"`
	// PriceMS is the time of the price behind TotalFiat of a venue balance row.
	PriceMS int64 `json:"price_ms,omitempty"`
}

// impliedBaseMargin fills the unknown margin of the base-currency cash row from the account's available
// funds (equity less margin, in the base currency): the margin of a snapshot that carries no positions' margin
// is what keeps the base cash from being free. Other currencies must be valued, else nothing is inferred.
func impliedBaseMargin(view *ledger.AccountView, available float64) {
	var others float64
	base := -1
	for i, c := range view.Cash {
		switch {
		case c.Currency == view.Base:
			base = i
		case c.FreeBase == nil:
			return
		default:
			others += *c.FreeBase
		}
	}
	if base < 0 || view.Cash[base].Margin != nil {
		return
	}
	margin := max(0, view.Cash[base].Free-(available-others))
	view.Cash[base].Margin = &margin
}
