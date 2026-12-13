package store

import (
	"context"

	"github.com/banbox/banbot/execution/ledger"
)

// AccountView reads the account's cash per currency and positions per instrument from its Book, valued with
// marks and the account's FX rates (LedgerEnv.SetFX).
func (s *Store) AccountView(ctx context.Context, marks ledger.Marks) (ledger.AccountView, error) {
	var out ledger.AccountView
	err := s.BookView(ctx, func(b *ledger.Book) error {
		out = b.AccountView(marks, s.Env().FX())
		return nil
	})
	return out, err
}
