package hub

import (
	"context"
	"errors"

	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/ledger"
)

func (h *Hub) TimeSeriesProjection(ctx context.Context, key ledger.AccountKey, request account.TimeSeriesProjectionRequest) (account.TimeSeriesProjectionPage, error) {
	var page account.TimeSeriesProjectionPage
	err := h.Use(ctx, key, func(borrow *account.SharedAccountBorrow) error {
		token, err := borrow.TimeSeriesProjectionToken(ctx, request)
		if err != nil {
			return err
		}
		if token != "" && request.Since == token {
			page = account.TimeSeriesProjectionPage{Token: token, Unchanged: true}
			return nil
		}
		page, err = borrow.TimeSeriesProjection(ctx, request)
		page.Token = token
		return err
	})
	return page, err
}

// HubTimeSeriesProjection binds a remote account to the same port as a local
// borrow. Closing a client does not release the hub's account owner.
type HubTimeSeriesProjection struct {
	Client  *HubClient
	Account ledger.AccountKey
}

func (p HubTimeSeriesProjection) TimeSeriesProjection(ctx context.Context, request account.TimeSeriesProjectionRequest) (account.TimeSeriesProjectionPage, error) {
	if p.Client == nil {
		return account.TimeSeriesProjectionPage{}, errors.New("execution: projection client missing")
	}
	return p.Client.TimeSeriesProjection(ctx, p.Account, request)
}

func (p HubTimeSeriesProjection) AdvanceProjection(ctx context.Context, name string, through int64) error {
	if p.Client == nil {
		return errors.New("execution: projection client missing")
	}
	return p.Client.AdvanceProjection(ctx, p.Account, name, through)
}

var _ account.TimeSeriesProjectionPort = HubTimeSeriesProjection{}
