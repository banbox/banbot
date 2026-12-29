package orders

import (
	"context"
	"encoding/json"
	"time"

	"github.com/banbox/banbot/core"
	exgvenue "github.com/banbox/banbot/exg/venue"
	"github.com/banbox/banbot/web/live/common"
	"github.com/banbox/banexg/errs"
)

// exchangeDataTimeout bounds one read of what the exchange holds, through the account owner or directly.
const exchangeDataTimeout = 45 * time.Second

// readExchange answers request with what the exchange holds about account. A Hub account is read by its owner,
// which holds the credentials; otherwise the robot's own venue is asked.
func readExchange[T any](h *Orders, ctx context.Context, account string, request core.ExchangeDataRequest) (T, *errs.Error) {
	var none, out T
	request.NowMS = h.NowMS()
	if _, _, _, remote := h.ExecutionAccount(account); remote {
		ctx, cancel := context.WithTimeout(ctx, exchangeDataTimeout)
		defer cancel()
		raw, bound, err := h.Deps.DashboardLedger(false).ExchangeData(ctx, request)
		if !bound {
			return none, errs.NewMsg(core.ErrBadConfig, common.ErrHubPrivateData)
		}
		if err == nil {
			err = json.Unmarshal(raw, &out)
		}
		if err != nil {
			return none, errs.NewMsg(core.ErrRunTime, "%s", err.Error())
		}
		return out, nil
	}
	if h.UnboundAccount(account) {
		return none, errs.NewMsg(core.ErrBadConfig, common.ErrNoAccountBinding)
	}
	exchange, exgErr := h.AccountExchange(account)
	if exgErr != nil {
		return none, exgErr
	}
	data, exgErr := exgvenue.ReadAccountData(exchange, account, request, nil)
	if exgErr != nil {
		return none, exgErr
	}
	typed, ok := data.(T)
	if !ok {
		return none, errs.NewMsg(core.ErrRunTime, "unexpected exchange data %T", data)
	}
	return typed, nil
}
