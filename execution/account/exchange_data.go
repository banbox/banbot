package account

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/banbox/banbot/core"
)

// ExchangeDataReader is an adapter that holds the account's credentials and can answer reads of what the
// exchange itself knows about it. Simulated accounts have none.
type ExchangeDataReader interface {
	ReadExchangeData(context.Context, core.ExchangeDataRequest) (json.RawMessage, error)
}

// ReadExchangeData answers a dashboard read through the account's own venue session.
func (b *SharedAccountBorrow) ReadExchangeData(ctx context.Context, request core.ExchangeDataRequest) (json.RawMessage, error) {
	var reader ExchangeDataReader
	if err := b.Use(func(s *SharedAccount) error {
		reader, _ = s.Opts.Adapter.(ExchangeDataReader)
		return nil
	}); err != nil {
		return nil, err
	}
	if reader == nil {
		return nil, errors.New("execution: this account is simulated; the exchange holds no data about it")
	}
	// outside Use: a read of the venue must not hold up the account
	return reader.ReadExchangeData(ctx, request)
}
