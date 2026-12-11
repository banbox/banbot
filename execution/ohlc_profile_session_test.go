package execution

import (
	"testing"
	"time"

	"github.com/banbox/banbot/calendar"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg"
)

// sessionTestIns returns an instrument bound to a calendar built from recurring sessions for 2024.
func sessionTestIns(t *testing.T, id, tz string, sessions ...calendar.Template) *orm.Instrument {
	t.Helper()
	cal, err := calendar.NewFromTemplates(calendar.TemplateSpec{TZ: tz, From: 20240101, To: 20241231, Sessions: sessions}, nil)
	if err != nil {
		t.Fatal(err)
	}
	cals := orm.NewCalendars(nil)
	cals.Set(id, cal)
	ins := cals.Bind(&orm.Instrument{ID: 1, Symbol: id, CalendarID: id})
	if ins.Calendar().Full() {
		t.Fatal("calendar not bound")
	}
	return ins
}

func aShareIns(t *testing.T) *orm.Instrument {
	return sessionTestIns(t, "XSHG", "Asia/Shanghai",
		calendar.Template{Kind: calendar.KindRegular, Start: 9*60 + 30, End: 11*60 + 30},
		calendar.Template{Kind: calendar.KindRegular, Start: 13 * 60, End: 15 * 60})
}

// A commodity future: the trading day begins with the night session of the evening before.
func nightFutureIns(t *testing.T) *orm.Instrument {
	return sessionTestIns(t, "SHFE", "Asia/Shanghai",
		calendar.Template{Kind: calendar.KindNight, Start: 21 * 60, End: 23 * 60},
		calendar.Template{Kind: calendar.KindRegular, Start: 9 * 60, End: 10*60 + 15},
		calendar.Template{Kind: calendar.KindRegular, Start: 10*60 + 30, End: 11*60 + 30},
		calendar.Template{Kind: calendar.KindRegular, Start: 13*60 + 30, End: 15 * 60})
}

func shanghaiMS(t *testing.T, value string) int64 {
	t.Helper()
	loc, err := time.LoadLocation("Asia/Shanghai")
	if err != nil {
		t.Fatal(err)
	}
	at, err := time.ParseInLocation("2006-01-02 15:04:05", value, loc)
	if err != nil {
		t.Fatal(err)
	}
	return at.UnixMilli()
}

const (
	secMS  = int64(1000)
	minMS  = 60 * secMS
	hourMS = 60 * minMS
)

// The matching clock of a session-grid bar runs from the bar's real open to its own EndMS and only inside
// sessions. Each row names the instant the fixed-length arithmetic (bar.Time + rate*tf) gave and shows it is
// not a time the bar traded at.
func TestOHLCClockSessionBars(t *testing.T) {
	stock, future := aShareIns(t), nightFutureIns(t)
	at := func(v string) int64 { return shanghaiMS(t, v) }
	for _, tc := range []struct {
		name            string
		ins             *orm.Instrument
		tfSecs          int
		label, end      string
		open            string
		tradeMS         int64
		rate            float64
		want, oldResult string
	}{
		// Daily bar: labelled by the local midnight, trades 09:30-11:30 and 13:00-15:00.
		{"stock 1d half", stock, 86400, "2024-03-05 00:00:00", "2024-03-05 15:00:00", "2024-03-05 09:30:00", 4 * hourMS, 0.5, "2024-03-05 11:30:00", "2024-03-05 12:00:00"},
		{"stock 1d late", stock, 86400, "2024-03-05 00:00:00", "2024-03-05 15:00:00", "2024-03-05 09:30:00", 4 * hourMS, 0.75, "2024-03-05 14:00:00", "2024-03-05 18:00:00"},
		{"stock 1d close", stock, 86400, "2024-03-05 00:00:00", "2024-03-05 15:00:00", "2024-03-05 09:30:00", 4 * hourMS, 1, "2024-03-05 15:00:00", "2024-03-06 00:00:00"},
		// 2h bars are 09:30-11:30 and 13:00-15:00; a 4h bar spans the lunch break.
		{"stock 4h across lunch", stock, 4 * 3600, "2024-03-05 09:30:00", "2024-03-05 15:00:00", "2024-03-05 09:30:00", 4 * hourMS, 0.625, "2024-03-05 13:30:00", "2024-03-05 12:00:00"},
		// 1h bars have no break inside: same length as the fixed grid, only the origin differs.
		{"stock 1h", stock, 3600, "2024-03-05 10:30:00", "2024-03-05 11:30:00", "2024-03-05 10:30:00", hourMS, 0.5, "2024-03-05 11:00:00", "2024-03-05 11:00:00"},
		// Futures day: opens 21:00 the evening before its label and trades 5h45m in four sessions.
		{"future 1d night", future, 86400, "2024-03-06 00:00:00", "2024-03-06 15:00:00", "2024-03-05 21:00:00", 5*hourMS + 45*minMS, 0.2, "2024-03-05 22:09:00", "2024-03-06 04:48:00"},
		{"future 1d day", future, 86400, "2024-03-06 00:00:00", "2024-03-06 15:00:00", "2024-03-05 21:00:00", 5*hourMS + 45*minMS, 0.8, "2024-03-06 13:51:00", "2024-03-06 19:12:00"},
		// 1h bars count trading time: the bar that opens at 10:00 holds the 10:15-10:30 break and ends 11:15.
		{"future 1h across break", future, 3600, "2024-03-06 10:00:00", "2024-03-06 11:15:00", "2024-03-06 10:00:00", hourMS, 0.4, "2024-03-06 10:39:00", "2024-03-06 10:24:00"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bar := &orm.SeriesOHLCV{Ins: tc.ins, Time: at(tc.label), EndMS: at(tc.end), Open: 10, High: 12, Low: 9, Close: 11}
			clock := newOHLCClock(bar, tc.tfSecs)
			if !clock.session || clock.start != at(tc.open) || clock.end != bar.EndMS || clock.spanMS != tc.tradeMS {
				t.Fatalf("clock = %+v, want open %d end %d trade %d", clock, at(tc.open), bar.EndMS, tc.tradeMS)
			}
			got := clock.at(tc.rate)
			if got != at(tc.want) {
				t.Fatalf("at(%v) = %s, want %s", tc.rate, time.UnixMilli(got).UTC(), tc.want)
			}
			old := bar.Time + int64(float64(tc.tfSecs)*tc.rate)*1000
			if old != at(tc.oldResult) {
				t.Fatalf("fixed-length reference = %s, want %s", time.UnixMilli(old).UTC(), tc.oldResult)
			}
			if got != old && tc.ins.Calendar().IsOpenAt(old) && old > clock.start && old < clock.end {
				t.Fatalf("the fixed-length time %s is a trading time of the bar: the row proves nothing", tc.oldResult)
			}
			// time -> rate -> time round trip, and the same instant counted back from the close
			if r := clock.rate(got); r < tc.rate-1e-9 || r > tc.rate+1e-9 {
				t.Fatalf("rate(at(%v)) = %v", tc.rate, r)
			}
			profile := OHLCProfile{}
			// (fill times are whole seconds, the count back from the close is not; the two ends of a break are
			// the same point of the bar's trading)
			back := profile.ProtectionTime(bar, float64(tc.tfSecs), bar.EndMS, tc.rate)
			if d := clock.elapsed(back) - clock.elapsed(got); d < -secMS || d > secMS || back < clock.start || back > clock.end {
				t.Fatalf("ProtectionTime = %s, want %s", time.UnixMilli(back).UTC(), tc.want)
			}
			if tc.rate < 1 {
				cut := profile.CutBar(bar, int64(tc.tfSecs)*1000, tc.rate)
				if cut.Time < got-secMS || cut.Time > got+secMS || cut.EndMS != bar.EndMS {
					t.Fatalf("CutBar starts %s ends %d, want %s", time.UnixMilli(cut.Time).UTC(), cut.EndMS, tc.want)
				}
				// A remainder resolves to the same bar: protections on it are timed on the full bar's clock.
				if rest := newOHLCClock(cut, tc.tfSecs); rest.start != clock.start || rest.spanMS != clock.spanMS {
					t.Fatalf("clock of the remainder = %+v", rest)
				}
			}
			if open := OHLCBarOpenMS(&orm.SeriesOHLCV{Ins: tc.ins, Time: bar.Time, EndMS: bar.EndMS, TimeFrame: tfName(tc.tfSecs)}); open != clock.start {
				t.Fatalf("OHLCBarOpenMS = %d, want %d", open, clock.start)
			}
		})
	}
}

func tfName(secs int) string {
	switch secs {
	case 3600:
		return "1h"
	case 4 * 3600:
		return "4h"
	}
	return "1d"
}

// Pending orders against session-grid bars: which bar an order may fill on, and when.
func TestOHLCMatchPendingSessionBars(t *testing.T) {
	stock, future := aShareIns(t), nightFutureIns(t)
	at := func(v string) int64 { return shanghaiMS(t, v) }
	profile := OHLCProfile{}
	day := &orm.SeriesOHLCV{Ins: stock, Time: at("2024-03-05 00:00:00"), EndMS: at("2024-03-05 15:00:00"), Open: 10, High: 12, Low: 9, Close: 11}

	// Created at the bar's own close: the fixed-length end (label + 24h) is nine hours later, so the old
	// arithmetic took the order for one created inside the bar and matched it against a bar that had closed.
	atClose := OHLCOrder{OrderType: banexg.OdTypeMarket, IsBuy: true, Enter: true, CreateAt: day.EndMS}
	if day.Time+86400*1000 <= atClose.CreateAt {
		t.Fatal("the fixed-length end must lie after the real close for this case")
	}
	if fill, matched := profile.MatchPending(day, atClose, 86400, 0); matched {
		t.Fatalf("an order created at the close filled on the closed bar: %+v", fill)
	}

	// Created at the previous close: fills at the open, timed at the real open and not at the midnight label.
	carried := OHLCOrder{OrderType: banexg.OdTypeMarket, IsBuy: true, Enter: true, CreateAt: at("2024-03-04 15:00:00")}
	fill, matched := profile.MatchPending(day, carried, 86400, 0)
	if !matched || fill.Price != day.Open || fill.Rate != 0 || fill.TimeMS != at("2024-03-05 09:30:00") {
		t.Fatalf("carried market order: matched=%v fill=%+v", matched, fill)
	}

	// A resting limit below the open fills when the price gets there: inside a session, before the close.
	limit := OHLCOrder{OrderType: banexg.OdTypeLimit, IsBuy: true, Enter: true, Price: 9.5, CreateAt: carried.CreateAt}
	fill, matched = profile.MatchPending(day, limit, 86400, 0)
	if !matched || fill.Price != 9.5 || fill.Rate <= 0 || fill.Rate >= 1 {
		t.Fatalf("limit: matched=%v fill=%+v", matched, fill)
	}
	if fill.TimeMS <= at("2024-03-05 09:30:00") || fill.TimeMS >= day.EndMS || !stock.Calendar().IsOpenAt(fill.TimeMS) {
		t.Fatalf("limit filled outside the bar's sessions: %s", time.UnixMilli(fill.TimeMS).UTC())
	}
	if old := day.Time + int64(float64(86400)*fill.Rate)*1000; stock.Calendar().IsOpenAt(old) && old > at("2024-03-05 09:30:00") {
		t.Fatalf("the fixed-length time %s happens to be a session time: the case proves nothing", time.UnixMilli(old).UTC())
	}

	// 1h bar 10:30-11:30, market order created at its open with a 0.5s delay. The fixed grid floors 02:30 UTC
	// to 02:00, so the old arithmetic placed the order half a bar in and priced it there instead of at the open.
	hour := &orm.SeriesOHLCV{Ins: stock, Time: at("2024-03-05 10:30:00"), EndMS: at("2024-03-05 11:30:00"), Open: 10, High: 12, Low: 9, Close: 11}
	atOpen := OHLCOrder{OrderType: banexg.OdTypeMarket, IsBuy: true, Enter: true, CreateAt: hour.Time}
	fill, matched = profile.MatchPending(hour, atOpen, 3600, 0.5)
	if !matched || fill.Rate != 0 || fill.Price != hour.Open || fill.TimeMS != hour.Time+500 {
		t.Fatalf("market order at the open of a session bar: matched=%v fill=%+v", matched, fill)
	}
	plain := &orm.SeriesOHLCV{Time: hour.Time, Open: 10, High: 12, Low: 9, Close: 11}
	if old, _ := profile.MatchPending(plain, atOpen, 3600, 0.5); old.Rate != 0.5 || old.Price == hour.Open {
		t.Fatalf("fixed-grid reference changed: %+v", old)
	}

	// Futures day bar: opens 21:00 the evening before its midnight label. An order created half an hour into
	// the night session is a mid-bar order (the old arithmetic saw an order from before the bar): it is
	// matched on what is left of the bar and never filled before it existed.
	night := &orm.SeriesOHLCV{Ins: future, Time: at("2024-03-06 00:00:00"), EndMS: at("2024-03-06 15:00:00"), Open: 100, High: 104, Low: 90, Close: 103}
	clock := newOHLCClock(night, 86400)
	inNight := OHLCOrder{OrderType: banexg.OdTypeLimit, IsBuy: true, Enter: true, Price: 95, CreateAt: at("2024-03-05 21:30:00")}
	if inNight.CreateAt-night.Time >= 1000 {
		t.Fatal("the order must precede the label for this case")
	}
	active := clock.rate(inNight.CreateAt)
	if want := 30.0 / 345; active < want-1e-9 || active > want+1e-9 {
		t.Fatalf("progress at 21:30 = %v, want 30 of 345 trading minutes", active)
	}
	fill, matched = profile.MatchPending(night, inNight, 86400, 0)
	if !matched || fill.Price != 95 || fill.Rate < active || fill.TimeMS < inNight.CreateAt || fill.TimeMS > night.EndMS || !future.Calendar().IsOpenAt(fill.TimeMS) {
		t.Fatalf("limit created in the night session: matched=%v fill=%+v", matched, fill)
	}

	// The same limit created at 14:00, an hour before the close: 285 of 345 trading minutes are gone and the
	// price has left 95 behind for good. Measured from the label, 14 of 24 hours are gone and the path is still
	// below 95: the old arithmetic filled an order at a price the market no longer traded at.
	late := inNight
	late.CreateAt = at("2024-03-06 14:00:00")
	if r := clock.rate(late.CreateAt); r < 285.0/345-1e-9 || r > 285.0/345+1e-9 {
		t.Fatalf("progress at 14:00 = %v, want 285 of 345 trading minutes", r)
	}
	if fill, matched = profile.MatchPending(night, late, 86400, 0); matched {
		t.Fatalf("limit below the rest of the bar filled: %+v", fill)
	}
	plainNight := &orm.SeriesOHLCV{Time: night.Time, Open: 100, High: 104, Low: 90, Close: 103}
	if _, matched = profile.MatchPending(plainNight, late, 86400, 0); !matched {
		t.Fatal("fixed-length reference changed: it must fill the late limit")
	}
}

// Around the clock the clock is the fixed-length arithmetic, with or without an instrument and EndMS.
func TestOHLCClockAroundTheClockIsUnchanged(t *testing.T) {
	const start = int64(1_700_006_400_000) // 2023-11-15 00:00 UTC
	cals := orm.NewCalendars(nil)
	crypto := cals.Bind(&orm.Instrument{ID: 2, Symbol: "BTC/USDT"})
	profile := OHLCProfile{}
	for _, tfSecs := range []int{60, 900, 3600, 86400, 7 * 86400} {
		tfMS := int64(tfSecs) * 1000
		plain := &orm.SeriesOHLCV{Time: start, Open: 100, High: 110, Low: 90, Close: 105}
		bound := &orm.SeriesOHLCV{Ins: crypto, Time: start, EndMS: start + tfMS, TimeFrame: "x", Open: 100, High: 110, Low: 90, Close: 105}
		for _, bar := range []*orm.SeriesOHLCV{plain, bound} {
			clock := newOHLCClock(bar, tfSecs)
			if clock.session || clock.start != start || clock.end != start+tfMS || clock.spanMS != tfMS || clock.secs != tfSecs {
				t.Fatalf("tf %d: clock = %+v", tfSecs, clock)
			}
			for _, rate := range []float64{0, 0.137, 0.5, 0.731, 0.999, 1} {
				if got, want := clock.at(rate), start+int64(float64(tfSecs)*rate)*1000; got != want {
					t.Fatalf("tf %d at(%v) = %d, want %d", tfSecs, rate, got, want)
				}
				if got, want := profile.ProtectionTime(bar, float64(tfSecs), start+tfMS, rate), start+tfMS-int64(float64(tfSecs)*(1-rate)*1000); got != want {
					t.Fatalf("tf %d ProtectionTime(%v) = %d, want %d", tfSecs, rate, got, want)
				}
				if got, want := profile.CutBar(bar, tfMS, rate).Time, start+int64(float64(tfMS)*rate); got != want {
					t.Fatalf("tf %d CutBar(%v).Time = %d, want %d", tfSecs, rate, got, want)
				}
			}
			for _, ts := range []int64{start, start + 999, start + 1500, start + tfMS/3, start + tfMS - 1} {
				if got, want := clock.rate(ts), float64(ts-start)/float64(tfMS); got != want {
					t.Fatalf("tf %d rate(%d) = %v, want %v", tfSecs, ts, got, want)
				}
				if got, want := clock.secRate(ts, start), float64((ts-start)/1000)/float64(tfSecs); got != want {
					t.Fatalf("tf %d secRate(%d) = %v, want %v", tfSecs, ts, got, want)
				}
			}
		}
		// Same fills for every order kind and creation time, bound or not.
		for _, order := range []OHLCOrder{
			{OrderType: banexg.OdTypeMarket, IsBuy: true, Enter: true, CreateAt: start - 5000},
			{OrderType: banexg.OdTypeMarket, IsBuy: false, Enter: true, CreateAt: start + 400},
			{OrderType: banexg.OdTypeLimit, IsBuy: true, Enter: true, Price: 95, CreateAt: start - 1},
			{OrderType: banexg.OdTypeLimit, IsBuy: true, Enter: true, Price: 95, CreateAt: start + tfMS/4},
			{OrderType: banexg.OdTypeLimit, IsBuy: false, Enter: true, Short: true, Price: 108, Stop: 96, CreateAt: start + tfMS/2},
			{OrderType: banexg.OdTypeMarket, IsBuy: true, Enter: true, Stop: 107, CreateAt: start - 1},
			{OrderType: banexg.OdTypeMarket, IsBuy: true, Enter: true, CreateAt: start + tfMS},
		} {
			a, am := profile.MatchPending(plain, order, tfSecs, 0.3)
			b, bm := profile.MatchPending(bound, order, tfSecs, 0.3)
			if a != b || am != bm {
				t.Fatalf("tf %d order %+v: plain %+v/%v, bound %+v/%v", tfSecs, order, a, am, b, bm)
			}
		}
	}
}

// The data-gap confirmation waits for the bars the calendar expects, not for gapBars fixed timeframes.
func TestGapConfirmDelayCountsCalendarBars(t *testing.T) {
	stock, future := aShareIns(t), nightFutureIns(t)
	at := func(v string) int64 { return shanghaiMS(t, v) }
	for _, tc := range []struct {
		name     string
		ins      *orm.Instrument
		tfMS     int64
		last     string
		gapBars  int
		minHours float64
		want     string
		oldDelay int64
	}{
		// Friday's close, four 1h bars: Monday's four bars. The fixed arithmetic confirmed at 19:00 on Friday.
		{"stock 1h over a weekend", stock, hourMS, "2024-03-08 15:00:00", 4, 1, "2024-03-11 15:00:00", 4 * hourMS},
		// Before lunch, two 1h bars: 13:00-15:00.
		{"stock 1h over lunch", stock, hourMS, "2024-03-05 11:30:00", 2, 1, "2024-03-05 15:00:00", 2 * hourMS},
		// Two daily bars after Friday's close end at Tuesday's close.
		{"stock 1d over a weekend", stock, 24 * hourMS, "2024-03-08 15:00:00", 2, 1, "2024-03-12 15:00:00", 48 * hourMS},
		// Three daily bars from Wednesday's close; the minimum hours do not shorten it.
		{"future 1d", future, 24 * hourMS, "2024-03-06 15:00:00", 3, 48, "2024-03-11 15:00:00", 72 * hourMS},
		// The minimum hours dominate two 1h bars.
		{"stock min hours", stock, hourMS, "2024-03-05 11:30:00", 2, 48, "2024-03-07 11:30:00", 48 * hourMS},
	} {
		t.Run(tc.name, func(t *testing.T) {
			last := at(tc.last)
			got := GapConfirmDelayMS(tc.ins.Calendar(), last, tc.tfMS, tc.gapBars, tc.minHours)
			if got != at(tc.want)-last+1 {
				t.Fatalf("confirmed at %s, want %s", time.UnixMilli(last+got-1).UTC(), tc.want)
			}
			if old := GapConfirmDelayMS(nil, last, tc.tfMS, tc.gapBars, tc.minHours); old != tc.oldDelay+1 {
				t.Fatalf("fixed-length reference = %d, want %d", old, tc.oldDelay+1)
			}
		})
	}
	// Around the clock: unchanged, whatever the last bar's end.
	for _, last := range []int64{0, 1_700_006_400_000, 1_700_006_412_345} {
		if got := GapConfirmDelayMS(calendar.FullDay, last, 15*minMS, 20, 0); got != 48*hourMS+1 {
			t.Fatalf("15m default minimum: %d", got)
		}
		if got := GapConfirmDelayMS(calendar.FullDay, last, 24*hourMS, 20, 48); got != 20*24*hourMS+1 {
			t.Fatalf("1d bar count: %d", got)
		}
	}
}

// The owner's max_simul_open round is the robot-supplied session bar label when there is one.
func TestAdmissionRoundUsesSessionLabel(t *testing.T) {
	stock := aShareIns(t)
	created := shanghaiMS(t, "2024-03-05 10:30:00") // close of 09:30-10:30 = open of 10:30-11:30
	label := stock.Calendar().Align(hourMS, created)
	if label != created {
		t.Fatalf("label = %d, want the bar opening at 10:30", label)
	}
	epoch := admissionRound(&TimeSeriesMetadata{TimeFrame: "1h", CreatedMS: created})
	if epoch != created-30*minMS {
		t.Fatalf("epoch round = %d: the fixed grid puts 10:30 in the 10:00 period", epoch)
	}
	// 10:30 and 10:59 are one session bar and one epoch hour, but 10:59 and 11:00 are one session bar and two
	// epoch hours: the fixed grid would reset the counter in the middle of a bar.
	for _, tc := range []struct {
		at        string
		wantRound int64
	}{
		{"2024-03-05 10:30:00", label}, {"2024-03-05 10:59:00", label}, {"2024-03-05 11:00:00", label},
		{"2024-03-05 11:30:00", shanghaiMS(t, "2024-03-05 13:00:00")}, // the close before lunch: the next bar
	} {
		ms := shanghaiMS(t, tc.at)
		round := admissionRound(&TimeSeriesMetadata{TimeFrame: "1h", CreatedMS: ms, RoundMS: stock.Calendar().Align(hourMS, ms)})
		if round != tc.wantRound {
			t.Fatalf("%s: round = %d, want %d", tc.at, round, tc.wantRound)
		}
	}
	if a, b := admissionRound(&TimeSeriesMetadata{TimeFrame: "1h", CreatedMS: shanghaiMS(t, "2024-03-05 10:59:00")}),
		admissionRound(&TimeSeriesMetadata{TimeFrame: "1h", CreatedMS: shanghaiMS(t, "2024-03-05 11:00:00")}); a == b {
		t.Fatal("epoch reference: 10:59 and 11:00 must be different fixed periods")
	}
	if admissionRound(&TimeSeriesMetadata{TimeFrame: "ws", CreatedMS: created, RoundMS: label}) != 0 {
		t.Fatal("ws requests have no round")
	}
}
