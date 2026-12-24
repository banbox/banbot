package entry

import (
	"context"

	"github.com/banbox/banbot/execution/store"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// ledgerMoneyScales reads the money scales the account ledger at path was written with, before any instrument of
// the account is derived: they win over the venue's current currency precision (venuepkg.BanexgRules.Scales).
func ledgerMoneyScales(ctx context.Context, path string) (store.MoneyScales, error) {
	scales, err := store.ReadMoneyScales(ctx, path)
	if err != nil {
		return scales, err
	}
	if mixed := scales.Mixed(); mixed != "" {
		log.Warn("account ledger holds several money scales of one currency: persisted instruments keep theirs, new ones use the largest",
			zap.String("ledger", path), zap.String("instruments", mixed))
	}
	return scales, nil
}
