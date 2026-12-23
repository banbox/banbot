package venue

import (
	"context"
	"encoding/json"

	"github.com/banbox/banbot/core"
	exgvenue "github.com/banbox/banbot/exg/venue"
	"github.com/banbox/banexg"
)

// ReadExchangeData implements account.ExchangeDataReader with the adapter's venue session.
func (a *BanexgAdapter) ReadExchangeData(ctx context.Context, request core.ExchangeDataRequest) (json.RawMessage, error) {
	out, err := exgvenue.ReadAccountData(a.exchange, a.config.Account.Account, request, map[string]any{banexg.ParamContext: ctx})
	if err != nil {
		return nil, err
	}
	return json.Marshal(out)
}
