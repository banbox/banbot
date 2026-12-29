package venue

import (
	"context"
	"errors"
	"fmt"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	exgvenue "github.com/banbox/banbot/exg/venue"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// settledFee is a fee in the instrument's settlement currency. offCash is the part the venue charged in another
// asset (a BNB discount): the trade bears it, the settled cash of the account does not move by it.
type settledFee struct {
	total, offCash dnum.Dec
}

func (f *settledFee) add(o settledFee) {
	f.total, f.offCash = f.total.Add(o.total), f.offCash.Add(o.offCash)
}

// orderFee is the cumulative fee of an order. A fee in the settlement currency is taken as reported; one in another
// currency, or a mix (banexg.SumFees leaves Currency empty), is converted fill by fill.
func (a *BanexgAdapter) orderFee(ctx context.Context, raw *banexg.Order, instrument ledger.Instrument) (settledFee, error) {
	var res settledFee
	if raw.Fee.Currency == instrument.SettlementCurrency {
		cost, err := ledger.DecimalBoundary(raw.Fee.Cost)
		return settledFee{total: cost}, err
	}
	if len(raw.Trades) == 0 {
		at := raw.LastTradeTimestamp
		if at == 0 {
			at = raw.LastUpdateTimestamp
		}
		return a.settleFee(ctx, raw.Fee, instrument, at)
	}
	var quantity dnum.Dec
	for _, trade := range raw.Trades {
		if trade == nil {
			return res, errors.New("execution: banexg fee trades are incomplete")
		}
		amount, err := ledger.DecimalBoundary(trade.Amount)
		if err != nil {
			return res, err
		}
		quantity = quantity.Add(amount)
		// a single-currency sum names the currency of every charged fill
		if raw.Fee.Currency != "" && trade.Fee != nil && trade.Fee.Cost != 0 && trade.Fee.Currency != raw.Fee.Currency {
			return res, errors.New("execution: banexg order and trade fee currencies disagree")
		}
		fee, err := a.settleFee(ctx, trade.Fee, instrument, trade.Timestamp)
		if err != nil {
			return res, err
		}
		res.add(fee)
	}
	filled, err := ledger.DecimalBoundary(raw.Filled)
	if err != nil || !quantity.Equal(filled) {
		return res, errors.Join(err, errors.New("execution: banexg fee trades do not cover the filled quantity"))
	}
	return res, nil
}

// settleFee is one charge in the settlement currency. Another currency is valued at its price when charged: the
// venue's own quote value where the settlement currency is the quote, else the open of that minute's candle of the
// pair on the same venue. Without a price it is an error, never a zero fee.
func (a *BanexgAdapter) settleFee(ctx context.Context, fee *banexg.Fee, instrument ledger.Instrument, atMS int64) (settledFee, error) {
	if fee == nil {
		return settledFee{}, errors.New("execution: banexg fee is missing")
	}
	cost, err := ledger.DecimalBoundary(fee.Cost)
	if err != nil || cost.IsZero() && fee.Currency != "" {
		return settledFee{}, err
	}
	settle := instrument.SettlementCurrency
	if fee.Currency == settle {
		return settledFee{total: cost}, nil
	}
	if fee.Currency == "" || atMS <= 0 {
		return settledFee{}, errors.New("execution: banexg fee lacks a currency or a charge time")
	}
	market, marketErr := a.exchange.GetMarket(a.byID[instrument.ID].Symbol)
	if marketErr != nil || market == nil {
		return settledFee{}, errors.Join(errors.New("execution: no market to value a fee charged in "+fee.Currency), marketErr)
	}
	// A spot fee in the traded asset comes out of the quantity held, which no cash conversion can express.
	if instrument.IsSpot() && fee.Currency == market.Base {
		return settledFee{}, fmt.Errorf("execution: a spot fee charged in the traded asset %s is not supported", fee.Currency)
	}
	value := dnum.Zero
	if market.Quote == settle && fee.QuoteCost != 0 {
		if value, err = ledger.DecimalBoundary(fee.QuoteCost); err != nil {
			return settledFee{}, err
		}
	} else {
		rate, err := a.assetRate(ctx, fee.Currency, settle, atMS)
		if err != nil {
			return settledFee{}, err
		}
		value = cost.Mul(rate)
	}
	value = value.Round(instrument.MoneyScale)
	return settledFee{total: value, offCash: value}, nil
}

// assetRate is the price of one unit of from in to at atMS: the open of that minute on a market of the pair, direct
// or inverse. The open of a minute never changes, so a repeated query of one order values its fee the same. A price
// that cannot be read now (network, or a minute the venue has not published yet) is a transient error
// (account.TransientAccountReadError): the account stays unready and retries instead of freezing.
func (a *BanexgAdapter) assetRate(ctx context.Context, from, to string, atMS int64) (dnum.Dec, error) {
	const minuteMS int64 = 60000
	minute := atMS / minuteMS * minuteMS
	key := fmt.Sprintf("%s/%s/%d", from, to, minute)
	if cached, ok := a.rates.Load(key); ok {
		return cached.(dnum.Dec), nil
	}
	var failure error
	for _, pair := range []struct {
		symbol  string
		inverse bool
	}{{from + "/" + to + ":" + to, false}, {from + "/" + to, false}, {to + "/" + from + ":" + from, true}, {to + "/" + from, true}} {
		if _, e := a.exchange.GetMarket(pair.symbol); e != nil {
			continue // not a pair of this venue: it must not hide the failure of one that is
		}
		var rows []*banexg.Kline
		err := a.invoke(ctx, func() error {
			fetcher, e := exgvenue.Require[banexg.OHLCVFetcher](a.exchange)
			if e != nil {
				return e
			}
			result, e := fetcher.FetchOHLCV(pair.symbol, "1m", minute, 1, a.params(ctx))
			rows = result
			if e != nil {
				return e
			}
			return nil
		})
		if err != nil {
			failure = err
			continue
		}
		for _, row := range rows {
			if row == nil || row.Time != minute || !(row.Open > 0) {
				continue
			}
			rate := dnum.NewFromFloat(row.Open)
			if pair.inverse {
				rate = dnum.NewFromInt(1).DivRound(rate, 18)
			}
			a.rates.Store(key, rate)
			return rate, nil
		}
	}
	// the transient code first: it classifies the whole error, whatever the last read failed with
	return dnum.Zero, errors.Join(errs.NewMsg(errs.CodeSystemBusy, "execution: no %s/%s price at %d for a fee charged in %s", from, to, atMS, from), failure)
}
