package venue

import (
	"encoding/json"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// ReadAccountData answers one core.ExchangeDataRequest for account on exchange. params are passed to every
// request next to the account name. The result is []*banexg.Order (conditional orders included),
// []*banexg.Position, []*banexg.Income or, for statements, the json.RawMessage of the exchange.
func ReadAccountData(exchange banexg.Venue, account string, r core.ExchangeDataRequest, params map[string]any) (any, *errs.Error) {
	args := func(algo bool) map[string]any {
		out := map[string]any{banexg.ParamAccount: account}
		for k, v := range params {
			out[k] = v
		}
		if algo {
			out[banexg.ParamAlgoOrder] = true
		}
		return out
	}
	switch r.Kind {
	case core.ExchangeDataProbe:
		return true, nil
	case core.ExchangeDataOrders:
		fetcher, err := Require[banexg.OrderFetcher](exchange)
		if err != nil {
			return nil, err
		}
		orders, err := fetcher.FetchOrders(r.Symbol, r.SinceMS, r.Limit, args(false))
		if err != nil {
			return nil, err
		}
		algo, algoErr := fetcher.FetchOrders(r.Symbol, r.SinceMS, r.Limit, args(true))
		if algoErr != nil {
			log.Error("fetch algo orders fail", zap.Error(algoErr))
			return orders, nil
		}
		return append(orders, algo...), nil
	case core.ExchangeDataPositions:
		fetcher, err := Require[banexg.PositionFetcher](exchange)
		if err != nil {
			return nil, err
		}
		return fetcher.FetchPositions(r.Symbols, args(false))
	case core.ExchangeDataIncomes:
		fetcher, err := Require[banexg.IncomeFetcher](exchange)
		if err != nil {
			return nil, err
		}
		return fetcher.FetchIncomeHistory(r.IncomeType, r.Symbol, r.SinceMS, r.Limit, args(false))
	case core.ExchangeDataDownloadStart:
		rsp, err := StartAccountDownload(exchange, r.Source, account, r.SinceMS, r.EndMS, r.NowMS)
		if err != nil {
			return nil, err
		}
		return json.RawMessage(rsp.Content), nil
	case core.ExchangeDataDownloadStatus:
		rsp, err := GetAccountDownload(exchange, r.Source, account, r.DownloadID, r.NowMS)
		if err != nil {
			return nil, err
		}
		return json.RawMessage(rsp.Content), nil
	}
	return nil, errs.NewMsg(errs.CodeParamInvalid, "unknown exchange data request %q", r.Kind)
}
