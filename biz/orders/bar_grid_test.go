package orders

import (
	"testing"
	"time"

	"github.com/banbox/banbot/execution/sim"
	"github.com/banbox/banbot/market/calendar"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg/utils"
)

func gridTestIns(t *testing.T, id string, sessions ...calendar.Template) *orm.Instrument {
	t.Helper()
	cal, err := calendar.NewFromTemplates(calendar.TemplateSpec{TZ: "Asia/Shanghai", From: 20240101, To: 20241231, Sessions: sessions}, nil)
	if err != nil {
		t.Fatal(err)
	}
	cals := orm.NewCalendars(nil)
	cals.Set(id, cal)
	ins := cals.Bind(&orm.Instrument{ID: 1, Symbol: id, CalendarID: id})
	if SessionCalendar(ins) == nil {
		t.Fatal("calendar not bound")
	}
	return ins
}

func gridStock(t *testing.T) *orm.Instrument {
	return gridTestIns(t, "XSHG",
		calendar.Template{Kind: calendar.KindRegular, Start: 9*60 + 30, End: 11*60 + 30},
		calendar.Template{Kind: calendar.KindRegular, Start: 13 * 60, End: 15 * 60})
}

func gridFuture(t *testing.T) *orm.Instrument {
	return gridTestIns(t, "SHFE",
		calendar.Template{Kind: calendar.KindNight, Start: 21 * 60, End: 23 * 60},
		calendar.Template{Kind: calendar.KindRegular, Start: 9 * 60, End: 10*60 + 15},
		calendar.Template{Kind: calendar.KindRegular, Start: 10*60 + 30, End: 11*60 + 30},
		calendar.Template{Kind: calendar.KindRegular, Start: 13*60 + 30, End: 15 * 60})
}

func gridMS(t *testing.T, value string) int64 {
	t.Helper()
	loc, err := time.LoadLocation("Asia/Shanghai")
	if err != nil {
		t.Fatal(err)
	}
	at, err := time.ParseInLocation("2006-01-02 15:04", value, loc)
	if err != nil {
		t.Fatal(err)
	}
	return at.UnixMilli()
}

func gridFmt(ms int64) string {
	loc, _ := time.LoadLocation("Asia/Shanghai")
	return time.UnixMilli(ms).In(loc).Format("2006-01-02 15:04")
}

// StopEnterBars / StopBars expire after N bars of the instrument's calendar. "old" is the fixed arithmetic
// (now + N*tf) the rows replace: it expires an order inside a break or a night, where no bar ends, so the
// expiry was taken at whatever bar closed next, after fewer (or more) bars than asked.
func TestBarsAheadEndCountsTradingBars(t *testing.T) {
	stock, future := gridStock(t), gridFuture(t)
	for _, tc := range []struct {
		name      string
		ins       *orm.Instrument
		tf        string
		now       string
		n         int
		want, old string
	}{
		// 10:30 close, 3 bars: 10:30-11:30, 13:00-14:00, 14:00-15:00. Old: 13:30, mid-bar after 2 bars.
		{"stock 1h across lunch", stock, "1h", "2024-03-05 10:30", 3, "2024-03-05 15:00", "2024-03-05 13:30"},
		// Day's last close, 2 bars: the first two of the next day. Old: 17:00, so the order died at the first
		// bar of the next day, one bar early.
		{"stock 1h overnight", stock, "1h", "2024-03-05 15:00", 2, "2024-03-06 11:30", "2024-03-05 17:00"},
		// Friday's close, 1 daily bar: Monday. Old: Saturday 15:00 (Monday as well, by accident); 2 bars
		// make the difference visible: Tuesday against Sunday.
		{"stock 1d weekend", stock, "1d", "2024-03-08 15:00", 2, "2024-03-12 15:00", "2024-03-10 15:00"},
		// A daily order placed mid-session: the forming day does not count.
		{"stock 1d mid-day", stock, "1d", "2024-03-05 10:00", 1, "2024-03-06 15:00", "2024-03-06 10:00"},
		// Futures, placed at the day's close: the next daily bar begins at 21:00 the same evening.
		{"future 1d at close", future, "1d", "2024-03-05 15:00", 1, "2024-03-06 15:00", "2024-03-06 15:00"},
		// Placed in the night session: that trading day (label: next midnight) is already forming.
		{"future 1d in night", future, "1d", "2024-03-05 21:30", 1, "2024-03-07 15:00", "2024-03-06 21:30"},
		// 1h bars of the night session and the next morning: 21-22, 22-23, 09-10.
		{"future 1h night to day", future, "1h", "2024-03-05 21:00", 3, "2024-03-06 10:00", "2024-03-06 00:00"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			now := gridMS(t, tc.now)
			if got := barsAheadEndMS(tc.ins, tc.tf, now, tc.n); got != gridMS(t, tc.want) {
				t.Fatalf("expires %s, want %s", gridFmt(got), tc.want)
			}
			if old := barsAheadEndMS(nil, tc.tf, now, tc.n); old != gridMS(t, tc.old) {
				t.Fatalf("fixed-length reference %s, want %s", gridFmt(old), tc.old)
			}
		})
	}
	// Around the clock: now + N*tf for any clock value, aligned or not.
	cals := orm.NewCalendars(nil)
	crypto := cals.Bind(&orm.Instrument{ID: 2, Symbol: "BTC/USDT"})
	for _, ins := range []*orm.Instrument{nil, crypto} {
		for _, tf := range []string{"1m", "15m", "1h", "1d", "1w"} {
			for _, now := range []int64{1_700_006_400_000, 1_700_006_412_345} {
				for _, n := range []int{1, 3, 20} {
					if got, want := barsAheadEndMS(ins, tf, now, n), now+int64(n*utils.TFToSecs(tf))*1000; got != want {
						t.Fatalf("%s n=%d: %d, want %d", tf, n, got, want)
					}
				}
			}
		}
	}
}

// The entry round (max_simul_open) is the bar that is not closed yet. The fixed grid floors a session
// timestamp into periods that are not bars: two decisions of one bar land in two rounds, or two bars in one.
func TestBarRoundFollowsSessionBars(t *testing.T) {
	stock, future := gridStock(t), gridFuture(t)
	for _, tc := range []struct {
		name      string
		ins       *orm.Instrument
		tf        string
		now       string
		want, old string
	}{
		{"stock 1h at open of bar", stock, "1h", "2024-03-05 10:30", "2024-03-05 10:30", "2024-03-05 10:00"},
		{"stock 1h mid bar", stock, "1h", "2024-03-05 11:10", "2024-03-05 10:30", "2024-03-05 11:00"},
		{"stock 1h lunch", stock, "1h", "2024-03-05 11:30", "2024-03-05 13:00", "2024-03-05 11:00"},
		{"stock 1h after close", stock, "1h", "2024-03-05 15:00", "2024-03-06 09:30", "2024-03-05 15:00"},
		// Daily: the label is the local midnight; the fixed grid uses UTC midnights (08:00 local).
		{"stock 1d in session", stock, "1d", "2024-03-05 10:00", "2024-03-05 00:00", "2024-03-05 08:00"},
		{"stock 1d after close", stock, "1d", "2024-03-05 15:00", "2024-03-06 00:00", "2024-03-05 08:00"},
		{"stock 1d friday close", stock, "1d", "2024-03-08 15:00", "2024-03-11 00:00", "2024-03-08 08:00"},
		// The night session belongs to the next trading day.
		{"future 1d night", future, "1d", "2024-03-05 21:30", "2024-03-06 00:00", "2024-03-05 08:00"},
		{"future 1d next morning", future, "1d", "2024-03-06 09:30", "2024-03-06 00:00", "2024-03-06 08:00"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			now := gridMS(t, tc.now)
			if got := barRoundMS(tc.ins, tc.tf, now); got != gridMS(t, tc.want) {
				t.Fatalf("round %s, want %s", gridFmt(got), tc.want)
			}
			if old := barRoundMS(nil, tc.tf, now); old != gridMS(t, tc.old) {
				t.Fatalf("fixed-grid reference %s, want %s", gridFmt(old), tc.old)
			}
			if got := timeSeriesRoundMS(tc.ins, tc.tf, now); got != gridMS(t, tc.want) {
				t.Fatalf("round named to the owner %s, want %s", gridFmt(got), tc.want)
			}
		})
	}
	// Rounds never go back as the clock advances (the manager resets its counters on a larger key).
	for _, ins := range []*orm.Instrument{stock, future} {
		for _, tf := range []string{"15m", "1h", "1d"} {
			prev := int64(0)
			for now := gridMS(t, "2024-03-04 00:00"); now < gridMS(t, "2024-03-12 00:00"); now += 7 * 60_000 {
				round := barRoundMS(ins, tf, now)
				if round < prev {
					t.Fatalf("%s %s: round went back at %s", ins.Symbol, tf, gridFmt(now))
				}
				prev = round
			}
		}
	}
	cals := orm.NewCalendars(nil)
	crypto := cals.Bind(&orm.Instrument{ID: 2, Symbol: "BTC/USDT"})
	for _, tf := range []string{"1m", "15m", "1h", "1d", "3d", "1w"} {
		for _, now := range []int64{1_700_006_400_000, 1_700_006_412_345, 1_709_999_999_999} {
			want := utils.AlignTfMSecs(now, int64(utils.TFToSecs(tf)*1000))
			if got := barRoundMS(crypto, tf, now); got != want {
				t.Fatalf("%s: %d, want %d", tf, got, want)
			}
			if got := barRoundMS(nil, tf, now); got != want {
				t.Fatalf("%s without instrument: %d, want %d", tf, got, want)
			}
			if got := timeSeriesRoundMS(crypto, tf, now); got != 0 {
				t.Fatalf("%s: around the clock the owner derives the round, got %d", tf, got)
			}
		}
	}
}

// canClose lets an order be closed once 0.9 bars have traded since its entry. "old" is (to-from)/tf.
func TestBarsElapsedCountsTradingTime(t *testing.T) {
	stock, future := gridStock(t), gridFuture(t)
	for _, tc := range []struct {
		name     string
		ins      *orm.Instrument
		tf       string
		from, to string
		want     float64
		old      float64
	}{
		// One daily bar later. The wall clock says 1 as well.
		{"stock 1d next close", stock, "1d", "2024-03-05 15:00", "2024-03-06 15:00", 1, 1},
		// Entered at Friday's close, Monday's close is one bar later, not three.
		{"stock 1d weekend", stock, "1d", "2024-03-08 15:00", "2024-03-11 15:00", 1, 3},
		// Entered at the open, the same day's close is a whole bar: the wall clock saw 5.5h of 24h and
		// refused the close.
		{"stock 1d same day", stock, "1d", "2024-03-05 09:30", "2024-03-05 15:00", 1, 5.5 / 24},
		// Lunch is not trading time: 11:30 -> 13:00 is no bar at all, the wall clock counted 1.5.
		{"stock 1h lunch", stock, "1h", "2024-03-05 11:30", "2024-03-05 13:00", 0, 1.5},
		{"stock 1h across lunch", stock, "1h", "2024-03-05 11:00", "2024-03-05 13:30", 1, 2.5},
		// Overnight: the day's last close to the next day's first close is one bar, not 19.5.
		{"stock 1h overnight", stock, "1h", "2024-03-05 15:00", "2024-03-06 10:30", 1, 19.5},
		// Futures 1h bar 10:00-11:15 holds a 15 minute break: 10:00 -> 10:45 is half of it.
		{"future 1h break", future, "1h", "2024-03-06 10:00", "2024-03-06 10:45", 0.5, 0.75},
		// Futures day entered in the night session at 22:00 (1h of 5h45m gone), closed at 15:00.
		{"future 1d from night", future, "1d", "2024-03-05 22:00", "2024-03-06 15:00", 1 - 60.0/345, 17.0 / 24},
	} {
		t.Run(tc.name, func(t *testing.T) {
			from, to := gridMS(t, tc.from), gridMS(t, tc.to)
			if got := barsElapsed(tc.ins, tc.tf, from, to); got < tc.want-1e-9 || got > tc.want+1e-9 {
				t.Fatalf("elapsed %v bars, want %v", got, tc.want)
			}
			if old := barsElapsed(nil, tc.tf, from, to); old < tc.old-1e-9 || old > tc.old+1e-9 {
				t.Fatalf("fixed-length reference %v, want %v", old, tc.old)
			}
		})
	}
}

// A bar without EndMS ends where its calendar says, and "opens" at its first session.
func TestSeriesBarBoundsFollowCalendar(t *testing.T) {
	stock, future := gridStock(t), gridFuture(t)
	for _, tc := range []struct {
		name          string
		ins           *orm.Instrument
		tf            string
		label         string
		open, end     string
		oldOpen, oldE string
	}{
		{"stock 1d", stock, "1d", "2024-03-05 00:00", "2024-03-05 09:30", "2024-03-05 15:00", "2024-03-05 00:00", "2024-03-06 00:00"},
		{"stock 1h", stock, "1h", "2024-03-05 13:00", "2024-03-05 13:00", "2024-03-05 14:00", "2024-03-05 13:00", "2024-03-05 14:00"},
		{"future 1d", future, "1d", "2024-03-06 00:00", "2024-03-05 21:00", "2024-03-06 15:00", "2024-03-06 00:00", "2024-03-07 00:00"},
		{"future 1h across break", future, "1h", "2024-03-06 10:00", "2024-03-06 10:00", "2024-03-06 11:15", "2024-03-06 10:00", "2024-03-06 11:00"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			evt := &orm.DataSeries{Ins: tc.ins, TimeFrame: tc.tf, TimeMS: gridMS(t, tc.label)}
			if got := SeriesEndMSForMatch(evt); got != gridMS(t, tc.end) {
				t.Fatalf("end %s, want %s", gridFmt(got), tc.end)
			}
			if got := seriesBarOpenMS(evt); got != gridMS(t, tc.open) {
				t.Fatalf("open %s, want %s", gridFmt(got), tc.open)
			}
			plain := &orm.DataSeries{TimeFrame: tc.tf, TimeMS: evt.TimeMS}
			if got := SeriesEndMSForMatch(plain); got != gridMS(t, tc.oldE) {
				t.Fatalf("fixed-length end %s, want %s", gridFmt(got), tc.oldE)
			}
			if got := seriesBarOpenMS(plain); got != gridMS(t, tc.oldOpen) {
				t.Fatalf("fixed-length open %s, want %s", gridFmt(got), tc.oldOpen)
			}
			// The bar's own EndMS always wins.
			evt.EndMS = evt.TimeMS + 1234
			if got := SeriesEndMSForMatch(evt); got != evt.EndMS {
				t.Fatalf("EndMS ignored: %d", got)
			}
		})
	}
}

// The recovered-gap booking time waits for the calendar's bars (see sim.GapConfirmDelayMS).
func TestGapConfirmDelayOnSessionCalendar(t *testing.T) {
	stock := gridStock(t)
	last := gridMS(t, "2024-03-08 15:00") // Friday's close
	hour := int64(3600_000)
	if got, want := gapConfirmDelayMS(stock.Calendar(), last, hour, 4, 1), gridMS(t, "2024-03-11 15:00")-last+1; got != want {
		t.Fatalf("delay %d, want %d (Monday's close)", got, want)
	}
	if got := gapConfirmDelayMS(nil, last, hour, 4, 1); got != 4*hour+1 {
		t.Fatalf("around the clock: %d", got)
	}
	if got := sim.GapFillTime(last, gridMS(t, "2024-03-12 10:00"), 0, gapConfirmDelayMS(stock.Calendar(), last, hour, 4, 1)); got != gridMS(t, "2024-03-11 15:00")+1 {
		t.Fatalf("booked at %s", gridFmt(got))
	}
}
