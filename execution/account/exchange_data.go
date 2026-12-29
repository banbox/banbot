package account

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"time"

	"github.com/banbox/banbot/core"
)

// ExchangeDataReader is an adapter that holds the account's credentials and can answer reads of what the
// exchange itself knows about it. Simulated accounts have none.
type ExchangeDataReader interface {
	ReadExchangeData(context.Context, core.ExchangeDataRequest) (json.RawMessage, error)
}

// The dashboard's reads share the request quota of the trading session, so one account reads one at a time and
// repeats of the same page within exchangeReadTTL are answered from memory.
const exchangeReadTTL = 3 * time.Second

type exchangeReads struct {
	turn  chan struct{} // capacity 1: the read in flight
	once  sync.Once
	cache map[string]exchangeRead // guarded by turn
}

type exchangeRead struct {
	body json.RawMessage
	atMS int64 // the request's NowMS
}

// ReadExchangeData answers a dashboard read through the account's own venue session.
func (b *SharedAccountBorrow) ReadExchangeData(ctx context.Context, request core.ExchangeDataRequest) (json.RawMessage, error) {
	var reader ExchangeDataReader
	var reads *exchangeReads
	if err := b.Use(func(s *SharedAccount) error {
		reader, _ = s.Opts.Adapter.(ExchangeDataReader)
		reads = &s.exchangeReads
		return nil
	}); err != nil {
		return nil, err
	}
	if reader == nil {
		return nil, errors.New("execution: this account is simulated; the exchange holds no data about it")
	}
	if request.Kind == core.ExchangeDataProbe {
		return reader.ReadExchangeData(ctx, request)
	}
	// outside Use: a read of the venue must not hold up the account
	return reads.do(ctx, reader, request)
}

func (r *exchangeReads) do(ctx context.Context, reader ExchangeDataReader, request core.ExchangeDataRequest) (json.RawMessage, error) {
	r.once.Do(func() { r.turn, r.cache = make(chan struct{}, 1), map[string]exchangeRead{} })
	select {
	case r.turn <- struct{}{}:
		defer func() { <-r.turn }()
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	identity := request
	identity.NowMS = 0
	key, err := json.Marshal(identity)
	if err != nil {
		return nil, err
	}
	// a statement request creates a download at the exchange and its status must be current
	cacheable := request.Kind != core.ExchangeDataDownloadStart && request.Kind != core.ExchangeDataDownloadStatus
	fresh := func(at int64) bool {
		age := request.NowMS - at
		return max(age, -age) < exchangeReadTTL.Milliseconds() // waiting requests may have been stamped earlier
	}
	for k, v := range r.cache {
		if !fresh(v.atMS) {
			delete(r.cache, k)
		}
	}
	if hit, ok := r.cache[string(key)]; ok && cacheable {
		return hit.body, nil
	}
	body, err := reader.ReadExchangeData(ctx, request)
	if err == nil && cacheable {
		r.cache[string(key)] = exchangeRead{body, request.NowMS}
	}
	return body, err
}
