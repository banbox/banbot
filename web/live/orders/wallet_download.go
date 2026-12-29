package orders

import (
	"context"
	"encoding/json"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/web/live/common"
	"github.com/banbox/banbot/web/live/portfolio"
	"github.com/banbox/banexg/errs"
)

// refreshWalletCore re-reads the balances of an account from the exchange.
func (h *Orders) refreshWalletCore(ctx context.Context, account string) (*portfolio.BalancePayload, error) {
	if _, _, backed, _ := h.ExecutionAccount(account); backed {
		return h.ReadBalance(ctx, account)
	}
	if h.UnboundAccount(account) {
		return nil, errs.NewMsg(core.ErrBadConfig, common.ErrNoAccountBinding)
	}
	wallet := h.Wallet(account)
	if wallet == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "runtime trading state is required")
	}
	if err := h.SyncWallet(wallet, true); err != nil {
		return nil, err
	}
	return h.WalletBalance(wallet), nil
}

// downloadStartArgs request an exchange statement for a date range.
type downloadStartArgs struct {
	StartTime string `json:"startTime" validate:"required"`
	EndTime   string `json:"endTime" validate:"required"`
	Source    string `json:"source" validate:"required"`
	Timezone  string `json:"timezone"`
}

// downloadReadArgs identify a statement requested earlier.
type downloadReadArgs struct {
	ID     string `json:"id" query:"id" validate:"required"`
	Source string `json:"source" query:"source" validate:"required"`
}

// downloadWindow parses the statement range of a download request in its display timezone.
func (h *Orders) downloadWindow(data downloadStartArgs) (startMS, endMS int64, err error) {
	location, locationErr := h.DisplayLocation(data.Timezone)
	if locationErr != nil {
		return 0, 0, errs.New(errs.CodeParamInvalid, locationErr)
	}
	if startMS, err = btime.ParseTimeMSInLocation(data.StartTime, location); err != nil {
		return 0, 0, errs.New(errs.CodeParamInvalid, err)
	}
	if endMS, err = btime.ParseTimeMSInLocation(data.EndTime, location); err != nil {
		return 0, 0, errs.New(errs.CodeParamInvalid, err)
	}
	return startMS, endMS, nil
}

func (h *Orders) startDownTradeCore(ctx context.Context, acc string, data downloadStartArgs) (json.RawMessage, error) {
	startMS, endMS, windowErr := h.downloadWindow(data)
	if windowErr != nil {
		return nil, windowErr
	}
	out, err := readExchange[json.RawMessage](h, ctx, acc, core.ExchangeDataRequest{
		Kind: core.ExchangeDataDownloadStart, Source: data.Source, SinceMS: startMS, EndMS: endMS,
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (h *Orders) downTradeCore(ctx context.Context, acc string, data downloadReadArgs) (json.RawMessage, error) {
	out, err := readExchange[json.RawMessage](h, ctx, acc, core.ExchangeDataRequest{
		Kind: core.ExchangeDataDownloadStatus, Source: data.Source, DownloadID: data.ID,
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}
