package entry

import (
	"context"
	"errors"

	exacct "github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/internal/lifecycle"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// loadMarketsAtStart loads an exchange's market table, waiting out a venue rate limit (account.StartupRetry).
func loadMarketsAtStart(ctx context.Context, exchange banexg.Venue) *errs.Error {
	err := exacct.StartupRetry.Do(ctx, "market table", func() error {
		if _, err := exchange.LoadMarkets(false, map[string]any{banexg.ParamContext: ctx}); err != nil {
			return err
		}
		return nil
	})
	if err == nil {
		return nil
	}
	code := errs.CodeRunTime
	var typed *errs.Error
	if errors.As(err, &typed) {
		code = typed.Code
	}
	return errs.New(code, err)
}

// startupAccountChecks is the venue part of an embedded account's start: recover the durable orders, fetch the
// settlements and reconcile, each waiting out a venue rate limit.
func startupAccountChecks(ctx context.Context, account *exacct.SharedAccountBorrow,
	recoverCash func(context.Context, *exacct.SharedAccountBorrow) error, id string, nowMS func() int64, journal *lifecycle.Journal) error {
	if err := exacct.StartupRetry.Do(ctx, "order recovery", func() error { return account.RecoverStartupOrders(ctx, journal) }); err != nil {
		return err
	}
	if err := exacct.StartupRetry.Do(ctx, "cash recovery", func() error { return recoverCash(ctx, account) }); err != nil {
		return err
	}
	return exacct.StartupRetry.Do(ctx, "account reconciliation", func() error { return account.ReconcileStartup(id, nowMS(), journal) })
}
