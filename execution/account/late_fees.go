package account

import (
	"context"
	"time"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/internal/botstatus"
)

// DefaultLateFeeCap is the default of SharedExecutionOptions.LateFeeCap: 0.2% of the account's cash.
const DefaultLateFeeCap = 0.002

// lateFeeAllowance is the adapter's late-fee allowance capped at LateFeeCap of the venue's cash; limit is the cap.
func (s *SharedAccount) lateFeeAllowance(ctx context.Context, cash dnum.Dec) (fees LateFees, limit dnum.Dec, err error) {
	reporter, ok := s.Executor.Adapter.(LateFeeReporter)
	if !ok {
		return LateFees{}, dnum.Zero, nil
	}
	fees = reporter.LateFees(ctx)
	ratio := s.Opts.LateFeeCap
	if ratio == 0 {
		ratio = DefaultLateFeeCap
	}
	limit = cash.Abs().Mul(dnum.NewFromFloat(max(ratio, 0)))
	if fees.Allowance.GreaterThan(limit) {
		fees.Allowance = limit
	}
	return fees, limit, nil
}

// feeNoticeAge is how long a fee may stay unread, with no cash difference yet, before it is reported.
const feeNoticeAge = 15 * time.Minute

// reportLateFees opens the fee_pending condition while unread fees explain a cash shortfall or stay unread for
// long, and clears it once they are read. A refused reconciliation is reported by its own error.
func (s *SharedAccount) reportLateFees(fees LateFees, limit, shortfall dnum.Dec, accepted bool) {
	key := s.AccountKey().Account + ":" + s.AccountKey().SettlementDomain
	age := time.Since(time.UnixMilli(fees.SinceMS))
	if fees.Orders == 0 || !accepted || !shortfall.IsPositive() && age < feeNoticeAge {
		if fees.Orders == 0 || accepted {
			botstatus.Clear(botstatus.FeePending, key)
		}
		return
	}
	botstatus.Set(botstatus.FeePending, key, "the venue has not stated the fees of filled orders yet; its cash may be below the ledger by up to the allowance",
		map[string]any{"account": s.AccountKey().Account, "currency": s.AccountKey().SettlementDomain, "orders": fees.Orders,
			"allowance": fees.Allowance.String(), "cap": limit.String(), "shortfall": dnum.Max(shortfall, dnum.Zero).String(),
			"since_ms": fees.SinceMS, "age_ms": age.Truncate(time.Minute).Milliseconds()})
}
