package download

import (
	"context"
	"testing"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/series"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// delistedVenue rejects every bar request, like a venue asked for a delisted symbol.
type delistedVenue struct{ *ormtest.RealDBGapVenue }

func (delistedVenue) FetchOHLCV(string, string, int64, int, map[string]interface{}) ([]*banexg.Kline, *errs.Error) {
	return nil, errs.NewMsg(core.ErrRunTime, "symbol delisted")
}

func (c *pendingCase) downloadRange(venue banexg.Venue, from, to int) (int, *errs.Error) {
	return downOHLCV2DBRangeWithOptions(c.sess, venue, c.ins, pendingTF, c.start+int64(from)*60_000,
		c.start+int64(to)*60_000, 0, nil, false, c.opts)
}

func (c *pendingCase) venueOf(spans ...[2]int) *ormtest.RealDBGapVenue {
	var bars []*banexg.Kline
	for _, s := range spans {
		bars = append(bars, c.bars(s[0], s[1])...)
	}
	return &ormtest.RealDBGapVenue{InfoX: &banexg.ExgInfo{ID: "p26"}, Bars: map[string][]*banexg.Kline{pendingTF: bars}}
}

// opens reads the stored bars of tf in the job window as minute offset -> open price.
func (c *pendingCase) opens(tf string) map[int]float64 {
	c.t.Helper()
	bars, err := series.On(c.sess).QueryOHLCV(context.Background(), c.ins, tf, c.start, c.stop(), 0, false)
	if err != nil {
		c.t.Fatal(err)
	}
	out := map[int]float64{}
	for _, k := range bars {
		out[int((k.Time-c.start)/60_000)] = k.Open
	}
	return out
}

func (c *pendingCase) wantOpens(tf string, want map[int]float64) {
	c.t.Helper()
	var got map[int]float64
	ok := false
	defer func() {
		if !ok {
			c.t.Logf("%s opens = %v, want %v", tf, got, want)
		}
	}()
	ormtest.RealDBEventually(c.t, tf+" bars", func() bool {
		got = c.opens(tf)
		if len(got) != len(want) {
			return false
		}
		for k, v := range want {
			if got[k] != v {
				return false
			}
		}
		return true
	})
	ok = true
}

func TestRealDBHoleAndCoarseBarsQuest(t *testing.T)     { runHoleAndCoarseBars(t, true) }
func TestRealDBHoleAndCoarseBarsTimescale(t *testing.T) { runHoleAndCoarseBars(t, false) }

func runHoleAndCoarseBars(t *testing.T, quest bool) {
	d := pendingDBFor(t, quest)
	st := d.open(t)
	newCase := func(n int) *pendingCase {
		return newPendingCase(t, d, st, newPendingInstrument(ormtest.RealDBRunID()), pendingStart(), n)
	}

	t.Run("recorded hole", func(t *testing.T) {
		c := newCase(400)
		c.t = t
		if _, err := c.downloadRange(c.venueOf([2]int{0, 10}, [2]int{200, 300}), 0, 300); err != nil {
			t.Fatal(err)
		}
		c.wantCovered([2]int{0, 10}, [2]int{200, 300})
		dead := delistedVenue{c.venueOf()}
		if num, err := c.downloadRange(dead, 0, 300); err != nil || num != 0 {
			t.Fatalf("download of a recorded hole = %d, %v", num, err)
		}
		c.wantCovered([2]int{0, 10}, [2]int{200, 300})
		if _, err := c.downloadRange(dead, 300, 400); err == nil {
			t.Fatal("a failed request of a never fetched range must fail the download")
		}
		if _, err := c.downloadRange(dead, 0, 400); err == nil {
			t.Fatal("a hole next to a never fetched range: the never fetched part must still fail")
		}
	})

	t.Run("first download builds every coarse bar", func(t *testing.T) {
		c := newCase(120)
		c.t = t
		if _, err := c.downloadRange(c.venueOf([2]int{0, 120}), 0, 120); err != nil {
			t.Fatal(err)
		}
		for tf, size := range map[string]int{"5m": 5, "15m": 15} {
			want := map[int]float64{}
			for i := 0; i < 120; i += size {
				want[i] = 100 + float64(i)
			}
			c.wantOpens(tf, want)
		}
	})

	t.Run("venue coarse bars stay where nothing was stored", func(t *testing.T) {
		c := newCase(60)
		c.t = t
		var direct []*banexg.Kline
		for i := 0; i < 60; i += 5 {
			direct = append(direct, &banexg.Kline{Time: c.start + int64(i)*60_000, Open: 9000, High: 9001, Low: 8999, Close: 9000, Volume: 1})
		}
		if _, err := series.On(c.sess).InsertKLinesAuto(context.Background(), "5m", c.ins, direct, false); err != nil {
			t.Fatal(err)
		}
		if _, err := c.downloadRange(c.venueOf([2]int{20, 30}), 0, 60); err != nil {
			t.Fatal(err)
		}
		want := map[int]float64{}
		for i := 0; i < 60; i += 5 {
			want[i] = 9000
		}
		want[20], want[25] = 120, 125
		c.wantOpens("5m", want)
	})

	t.Run("the bar before the downloaded range is left alone", func(t *testing.T) {
		c := newCase(60)
		c.t = t
		if _, err := c.downloadRange(c.venueOf([2]int{0, 30}), 0, 30); err != nil {
			t.Fatal(err)
		}
		// the venue's own 5m bar differs from the 1m aggregate
		direct := &banexg.Kline{Time: c.start + 25*60_000, Open: 9000, High: 9001, Low: 8999, Close: 9000, Volume: 1}
		if _, err := series.On(c.sess).InsertKLines(context.Background(), "5m", c.ins.ID, []*banexg.Kline{direct}); err != nil {
			t.Fatal(err)
		}
		want := map[int]float64{0: 100, 5: 105, 10: 110, 15: 115, 20: 120, 25: 9000}
		c.wantOpens("5m", want)
		if _, err := c.downloadRange(c.venueOf([2]int{30, 60}), 30, 60); err != nil {
			t.Fatal(err)
		}
		for i := 30; i < 60; i += 5 {
			want[i] = 100 + float64(i)
		}
		c.wantOpens("5m", want)
	})

	t.Run("bucket completed without a new bar", func(t *testing.T) {
		c := newCase(30)
		c.t = t
		venue := c.venueOf([2]int{0, 13}, [2]int{15, 30})
		if _, err := c.downloadRange(c.venueOf([2]int{0, 13}), 0, 13); err != nil {
			t.Fatal(err)
		}
		c.wantOpens("5m", map[int]float64{0: 100, 5: 105})
		if _, err := c.downloadRange(venue, 0, 30); err != nil {
			t.Fatal(err)
		}
		c.wantOpens("5m", map[int]float64{0: 100, 5: 105, 10: 110, 15: 115, 20: 120, 25: 125})
		c.wantOpens("15m", map[int]float64{0: 100, 15: 115})
	})
}
