package download

import (
	"testing"

	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

type listMSFetcher map[string]int64 // timeframe -> first bar the venue serves

func (f listMSFetcher) FetchOHLCV(_, timeframe string, since int64, _ int, _ map[string]interface{}) ([]*banexg.Kline, *errs.Error) {
	first, ok := f[timeframe]
	if !ok {
		return nil, errs.NewMsg(errs.CodeInvalidTimeFrame, "unsupported")
	}
	return []*banexg.Kline{{Time: max(since, first)}}, nil
}

func TestFetchListMS(t *testing.T) {
	const day = 24 * 60 * 60 * 1000
	listed := int64(18000 * day)
	cases := []struct {
		name  string
		venue listMSFetcher
		want  int64
	}{
		{"full 1m history", listMSFetcher{"1d": listed, "1m": listed + 3600000}, listed + 3600000},
		{"limited 1m history", listMSFetcher{"1d": listed, "1m": listed + 700*day}, listed},
		{"no daily bars", listMSFetcher{"1m": listed}, listed},
	}
	for _, c := range cases {
		got, err := fetchListMS(c.venue, "BTC/USDT")
		if err != nil || got != c.want {
			t.Errorf("%s: got %d (%v) want %d", c.name, got, err, c.want)
		}
	}
}
