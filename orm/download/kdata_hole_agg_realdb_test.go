package download

import (
	"testing"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm/ormtest"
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

}
