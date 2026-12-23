package runtime

import (
	"context"
	"fmt"

	"github.com/banbox/banbot/internal/goroutine"
	"github.com/banbox/banbot/orm/download"
	"github.com/banbox/banbot/orm/storage"
	scriptsignal "github.com/banbox/banbot/script/signal"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// exchangeRest fetches [start, end) closed bars from the REST API of the pair's data venue (venueOf: the data
// venue of the market that serves the pair, nil when none does).
func exchangeRest(venueOf func(pair string) banexg.Venue, options func() storage.KlineRuntimeOptions) scriptsignal.RestFetch {
	return func(ctx context.Context, pair, tf string, start, end int64) ([]*banexg.Kline, error) {
		var ex banexg.Venue
		if venueOf != nil {
			ex = venueOf(pair)
		}
		if ex == nil {
			return nil, fmt.Errorf("no market of this runtime serves %s", pair)
		}
		out := make(chan []*banexg.Kline, 8)
		done := make(chan *errs.Error, 1)
		goroutine.Go(ctx, "runtime.exchangeRest", func() {
			done <- download.FetchApiOHLCVWithOptions(ctx, ex, pair, tf, start, end, out, options())
			close(out)
		})
		var all []*banexg.Kline
		for batch := range out {
			all = append(all, batch...)
		}
		if err := <-done; err != nil {
			return nil, err
		}
		return all, nil
	}
}
