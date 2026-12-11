package orm

import (
	"math"
	"math/rand"
	"reflect"
	"testing"
	"time"

	"github.com/banbox/banbot/calendar"
	"github.com/banbox/banbot/core"
)

const rollTZ = "Asia/Shanghai"

// rollDays returns the local midnights (the 1d bar ts) of n consecutive weekdays from Monday 2024-03-04.
func rollDays(t testing.TB, n int) []int64 {
	t.Helper()
	loc, err := time.LoadLocation(rollTZ)
	if err != nil {
		t.Fatal(err)
	}
	out := make([]int64, 0, n)
	for d := time.Date(2024, 3, 4, 0, 0, 0, 0, loc); len(out) < n; d = d.AddDate(0, 0, 1) {
		if wd := d.Weekday(); wd != time.Saturday && wd != time.Sunday {
			out = append(out, d.UnixMilli())
		}
	}
	return out
}

func rollIns(id int32, symbol string, expiry string) *Instrument {
	ins := &Instrument{ID: id, Scope: "XR", Asset: "future", Kind: KindFuture, Symbol: symbol, Product: "rb", Base: "rb", Quote: "CNY"}
	if expiry != "" {
		loc, _ := time.LoadLocation(rollTZ)
		at, err := time.ParseInLocation("2006-01-02 15:04", expiry+" 15:00", loc)
		if err != nil {
			panic(err)
		}
		ins.Expiry = at.UnixMilli()
	}
	return ins
}

// rollBars builds bars on days[from:from+len(vals)], vals = {close, volume, oi}.
func rollBars(days []int64, from int, vals ...[3]float64) []RollBar {
	out := make([]RollBar, 0, len(vals))
	for i, v := range vals {
		out = append(out, RollBar{DayMS: days[from+i], Close: v[0], Volume: v[1], OI: v[2]})
	}
	return out
}

// rollConst repeats {close, volume, oi} n times.
func rollConst(n int, close, vol, oi float64) [][3]float64 {
	out := make([][3]float64, n)
	for i := range out {
		out[i] = [3]float64{close, vol, oi}
	}
	return out
}

func rollCal(t testing.TB) *calendar.Calendar {
	return testAShareCalendar(t, 20240101, 20241231)
}

// rollOpen is the effect time of a roll on a day-only calendar: the day's 1d bar label, which precedes the first
// session (see rollCalendar.startOf).
func rollOpen(t testing.TB, day int64) int64 {
	return day
}

func mustDerive(t *testing.T, cal *calendar.Calendar, cs []RollContract, rule RollRule) []RollSwitch {
	t.Helper()
	got, err := DeriveRolls(cal, cs, rule)
	if err != nil {
		t.Fatal(err)
	}
	return got
}

func rollSyms(sw []RollSwitch) []string {
	out := make([]string, 0, len(sw))
	for _, s := range sw {
		out = append(out, s.To.Symbol+":"+s.Reason)
	}
	return out
}

func TestParseRollKind(t *testing.T) {
	for in, want := range map[string]string{"": RollKindLead, "lead": RollKindLead, " Calendar ": RollKindCalendar, "VENUE": RollKindVenue} {
		if got, err := ParseRollKind(in); err != nil || got != want {
			t.Fatalf("ParseRollKind(%q) = %q, %v", in, got, err)
		}
	}
	if _, err := ParseRollKind("panama"); err == nil {
		t.Fatal("an additive kind must be rejected")
	}
	if _, err := DeriveRolls(nil, nil, RollRule{Kind: RollKindVenue}); err == nil {
		t.Fatal("kind venue has no local derivation")
	}
	if _, err := DeriveRolls(nil, nil, RollRule{Rank: -1}); err == nil {
		t.Fatal("a negative rank must be rejected")
	}
}

func TestDeriveRollsLeadNeedsVolumeAndOpenInterest(t *testing.T) {
	days := rollDays(t, 10)
	a, b := rollIns(1, "rb2403", "2024-03-29"), rollIns(2, "rb2405", "2024-05-15")
	// B grows: day 4 leads in volume only, day 5 in both.
	bBars := rollConst(4, 51, 50, 50)
	bBars = append(bBars, [3]float64{52, 120, 90}, [3]float64{53, 120, 130}, [3]float64{54, 130, 140}, [3]float64{55, 130, 140})
	got := mustDerive(t, rollCal(t), []RollContract{
		{Ins: b, Bars: rollBars(days, 0, bBars...)},
		{Ins: a, Bars: rollBars(days, 0, rollConst(8, 50, 100, 100)...)},
	}, RollRule{})
	if len(got) != 2 {
		t.Fatalf("switches = %v", rollSyms(got))
	}
	first, second := got[0], got[1]
	if first.From != nil || first.To != a || first.Reason != RollReasonInitial || first.EffectMS != rollOpen(t, days[0]) {
		t.Fatalf("initial = %+v", first)
	}
	if second.From != a || second.To != b || second.Reason != RollReasonLead || second.DecisionMS != days[5] ||
		second.EffectMS != rollOpen(t, days[6]) || second.FromClose != 50 || second.ToClose != 53 {
		t.Fatalf("roll = %+v", second)
	}
	if second.EffectMS <= days[5]+15*3600000 {
		t.Fatalf("the roll takes effect inside the decision day: %d", second.EffectMS)
	}
}

func TestDeriveRollsOpenInterestMissingFallsBackToVolume(t *testing.T) {
	days := rollDays(t, 6)
	a, b := rollIns(1, "rb2403", "2024-03-29"), rollIns(2, "rb2405", "2024-05-15")
	bBars := append(rollConst(3, 51, 50, math.NaN()), rollConst(3, 52, 150, 0)...)
	got := mustDerive(t, rollCal(t), []RollContract{
		{Ins: a, Bars: rollBars(days, 0, rollConst(6, 50, 100, 0)...)},
		{Ins: b, Bars: rollBars(days, 0, bBars...)},
	}, RollRule{})
	if len(got) != 2 || got[1].To != b || got[1].DecisionMS != days[3] {
		t.Fatalf("volume-only roll = %+v", got)
	}
}

func TestDeriveRollsLeadDays(t *testing.T) {
	days := rollDays(t, 12)
	a, b := rollIns(1, "rb2403", "2024-03-29"), rollIns(2, "rb2405", "2024-05-15")
	aBars := rollConst(12, 50, 100, 100)
	// B leads on days 3, 4 and 5 except for a break on day 4 in the first scenario.
	mkB := func(lead map[int]bool) []RollBar {
		var vals [][3]float64
		for i := 0; i < 12; i++ {
			if lead[i] {
				vals = append(vals, [3]float64{60, 200, 200})
			} else {
				vals = append(vals, [3]float64{60, 10, 10})
			}
		}
		return rollBars(days, 0, vals...)
	}
	run := func(lead map[int]bool, n int) []RollSwitch {
		return mustDerive(t, rollCal(t), []RollContract{
			{Ins: a, Bars: rollBars(days, 0, aBars...)}, {Ins: b, Bars: mkB(lead)},
		}, RollRule{LeadDays: n})
	}
	if got := run(map[int]bool{3: true, 4: true, 5: true}, 3); len(got) != 2 || got[1].DecisionMS != days[5] {
		t.Fatalf("3 consecutive days: %+v", got)
	}
	if got := run(map[int]bool{3: true, 5: true, 6: true}, 2); len(got) != 2 || got[1].DecisionMS != days[6] {
		t.Fatalf("a break resets the count: %+v", got)
	}
	if got := run(map[int]bool{3: true, 5: true, 7: true}, 2); len(got) != 1 {
		t.Fatalf("never two in a row: %+v", got)
	}
}

func TestDeriveRollsNeverRollsBackToAnEarlierExpiry(t *testing.T) {
	days := rollDays(t, 10)
	a, b := rollIns(1, "rb2403", "2024-06-28"), rollIns(2, "rb2405", "2024-05-15")
	// the held contract is A (more volume and OI on day 0); B expires earlier and leads from day 3 on
	got := mustDerive(t, rollCal(t), []RollContract{
		{Ins: a, Bars: rollBars(days, 0, rollConst(10, 50, 100, 100)...)},
		{Ins: b, Bars: rollBars(days, 0, append(rollConst(3, 50, 10, 10), rollConst(7, 50, 500, 500)...)...)},
	}, RollRule{})
	if len(got) != 1 || got[0].To != a {
		t.Fatalf("rolled back to an earlier expiry: %v", rollSyms(got))
	}
}

func TestDeriveRollsExpiryDays(t *testing.T) {
	days := rollDays(t, 10) // Mon 03-04 .. Fri 03-15
	a, b := rollIns(1, "rb2403", "2024-03-15"), rollIns(2, "rb2405", "2024-05-15")
	aBars, bBars := rollBars(days, 0, rollConst(10, 50, 100, 100)...), rollBars(days, 0, rollConst(10, 50, 10, 10)...)
	cs := []RollContract{{Ins: a, Bars: aBars}, {Ins: b, Bars: bBars}}

	got := mustDerive(t, rollCal(t), cs, RollRule{ExpiryDays: 2})
	// 03-13 (Wed): Thu and Fri remain = 2 trading days
	if len(got) != 2 || got[1].Reason != RollReasonExpiry || got[1].To != b || got[1].DecisionMS != days[7] ||
		got[1].EffectMS != rollOpen(t, days[8]) {
		t.Fatalf("expiry roll = %+v", got)
	}
	// without the rule the contract is held until its last day (the expiry date), then forced
	got = mustDerive(t, rollCal(t), cs, RollRule{})
	if len(got) != 2 || got[1].Reason != RollReasonExpired || got[1].DecisionMS != days[9] {
		t.Fatalf("expired roll = %+v", got)
	}
	// a contract without Expiry is never expiry-rolled
	a2 := rollIns(1, "rb2403", "")
	got = mustDerive(t, rollCal(t), []RollContract{{Ins: a2, Bars: aBars}, {Ins: b, Bars: bBars}}, RollRule{ExpiryDays: 2})
	if len(got) != 1 {
		t.Fatalf("no expiry known: %v", rollSyms(got))
	}
}

func TestDeriveRollsExpiredOrHaltedHolder(t *testing.T) {
	days := rollDays(t, 8)
	a, b := rollIns(1, "rb2405", "2024-05-15"), rollIns(2, "rb2407", "2024-07-15")
	// A has no bar from day 4 on; B trades all along with less volume
	got := mustDerive(t, rollCal(t), []RollContract{
		{Ins: a, Bars: rollBars(days, 0, rollConst(4, 50, 100, 100)...)},
		{Ins: b, Bars: rollBars(days, 0, rollConst(8, 60, 10, 10)...)},
	}, RollRule{})
	if len(got) != 2 || got[1].Reason != RollReasonExpired || got[1].DecisionMS != days[4] || got[1].To != b ||
		got[1].FromClose != 50 || got[1].ToClose != 60 || got[1].EffectMS != rollOpen(t, days[5]) {
		t.Fatalf("halted holder = %+v", got)
	}
	// only an earlier-expiry contract trades: the halted holder stays (no roll back)
	early := rollIns(3, "rb2403", "2024-03-29")
	got = mustDerive(t, rollCal(t), []RollContract{
		{Ins: a, Bars: rollBars(days, 0, rollConst(4, 50, 100, 100)...)},
		{Ins: early, Bars: rollBars(days, 0, rollConst(8, 40, 10, 10)...)},
	}, RollRule{})
	if len(got) != 1 {
		t.Fatalf("rolled back from a halted holder: %v", rollSyms(got))
	}
	// the holder's expiry date passes while it still has bars: switch on the last day
	exp := rollIns(1, "rb2403", "2024-03-07")
	got = mustDerive(t, rollCal(t), []RollContract{
		{Ins: exp, Bars: rollBars(days, 0, rollConst(8, 50, 100, 100)...)},
		{Ins: b, Bars: rollBars(days, 0, rollConst(8, 60, 10, 10)...)},
	}, RollRule{})
	if len(got) != 2 || got[1].Reason != RollReasonExpired || got[1].DecisionMS != days[3] {
		t.Fatalf("expiry date reached = %+v", got)
	}
}

func TestDeriveRollsRankTwo(t *testing.T) {
	days := rollDays(t, 10)
	a, b, c := rollIns(1, "rb2403", "2024-03-29"), rollIns(2, "rb2405", "2024-05-15"), rollIns(3, "rb2407", "2024-07-15")
	// days 0-4: A 100, B 80, C 10 (oi and volume); from day 5 B overtakes A
	mk := func(first, second float64) []RollBar {
		vals := rollConst(5, 50, first, first)
		vals = append(vals, rollConst(5, 50, second, second)...)
		return rollBars(days, 0, vals...)
	}
	cs := []RollContract{{Ins: a, Bars: mk(100, 60)}, {Ins: b, Bars: mk(80, 120)}, {Ins: c, Bars: mk(10, 10)}}
	r1 := mustDerive(t, rollCal(t), cs, RollRule{})
	if got := rollSyms(r1); !reflect.DeepEqual(got, []string{"rb2403:initial", "rb2405:lead"}) {
		t.Fatalf("rank 1 = %v", got)
	}
	r2 := mustDerive(t, rollCal(t), cs, RollRule{Rank: 2})
	if len(r2) != 2 || r2[0].To != b || r2[0].Reason != RollReasonInitial || r2[0].EffectMS != rollOpen(t, days[0]) {
		t.Fatalf("rank 2 start = %+v", r2)
	}
	// B became rank 1: the rank-2 holder is displaced at once, the best remaining is A (not C)
	if r2[1].To != a || r2[1].From != b || r2[1].Reason != RollReasonLead || r2[1].DecisionMS != days[5] {
		t.Fatalf("rank 2 displaced = %+v", r2[1])
	}
	r3 := mustDerive(t, rollCal(t), cs, RollRule{Rank: 3})
	if len(r3) != 1 || r3[0].To != c {
		t.Fatalf("rank 3 = %v", rollSyms(r3))
	}
}

func TestDeriveRollsCalendarKind(t *testing.T) {
	days := rollDays(t, 10) // 03-04 .. 03-15
	a, b, c := rollIns(1, "rb2403", "2024-03-15"), rollIns(2, "rb2404", "2024-03-29"), rollIns(3, "rb2405", "2024-05-15")
	cs := []RollContract{
		{Ins: c, Bars: rollBars(days, 0, rollConst(10, 53, 1, 1)...)},
		{Ins: a, Bars: rollBars(days, 0, rollConst(10, 51, 900, 900)...)},
		{Ins: b, Bars: rollBars(days, 0, rollConst(10, 52, 1, 1)...)},
	}
	r1 := mustDerive(t, rollCal(t), cs, RollRule{Kind: RollKindCalendar})
	if got := rollSyms(r1); !reflect.DeepEqual(got, []string{"rb2403:initial", "rb2404:expired"}) || r1[1].DecisionMS != days[9] ||
		r1[1].FromClose != 51 || r1[1].ToClose != 52 {
		t.Fatalf("calendar rank 1 = %v %+v", got, r1)
	}
	r2 := mustDerive(t, rollCal(t), cs, RollRule{Kind: RollKindCalendar, Rank: 2})
	if got := rollSyms(r2); !reflect.DeepEqual(got, []string{"rb2404:initial", "rb2405:expiry"}) || r2[1].DecisionMS != days[9] {
		t.Fatalf("calendar rank 2 = %v", got)
	}
	r1w := mustDerive(t, rollCal(t), cs, RollRule{Kind: RollKindCalendar, ExpiryDays: 2})
	if len(r1w) != 2 || r1w[1].Reason != RollReasonExpiry || r1w[1].DecisionMS != days[7] {
		t.Fatalf("calendar with expiry window = %+v", r1w)
	}
}

func TestDeriveRollsNightSessionEffectTime(t *testing.T) {
	cal := testTemplateCalendar(t, calendar.TemplateSpec{
		TZ: rollTZ, From: 20240101, To: 20241231,
		Sessions: []calendar.Template{
			{Kind: calendar.KindNight, Start: 21 * 60, End: 23 * 60},
			{Kind: calendar.KindRegular, Start: 9 * 60, End: 10*60 + 15},
			{Kind: calendar.KindRegular, Start: 10*60 + 30, End: 11*60 + 30},
			{Kind: calendar.KindRegular, Start: 13*60 + 30, End: 15 * 60},
		},
	}, true)
	days := rollDays(t, 6) // Mon 03-04 .. Mon 03-11
	a, b := rollIns(1, "rb2405", "2024-05-15"), rollIns(2, "rb2407", "2024-07-15")
	build := func(leadFrom int) []RollContract {
		bVals := append(rollConst(leadFrom, 50, 10, 10), rollConst(6-leadFrom, 50, 500, 500)...)
		return []RollContract{{Ins: a, Bars: rollBars(days, 0, rollConst(6, 50, 100, 100)...)}, {Ins: b, Bars: rollBars(days, 0, bVals...)}}
	}
	// decided on Thursday 03-07: the night session of Friday starts on Thursday 21:00
	got := mustDerive(t, cal, build(3), RollRule{})
	if len(got) != 2 || got[1].DecisionMS != days[3] || got[1].EffectMS != testCalMS(t, rollTZ, "2024-03-07 21:00") {
		t.Fatalf("Thursday decision = %+v, want effect Thursday 21:00", got[1])
	}
	// decided on Friday 03-08: the next trading day is Monday, whose night session starts on Friday 21:00
	got = mustDerive(t, cal, build(4), RollRule{})
	if len(got) != 2 || got[1].DecisionMS != days[4] || got[1].EffectMS != testCalMS(t, rollTZ, "2024-03-08 21:00") {
		t.Fatalf("Friday decision = %+v, want effect Friday 21:00", got[1])
	}
	if end := testCalMS(t, rollTZ, "2024-03-08 15:00"); got[1].EffectMS <= end {
		t.Fatal("the roll takes effect before the end of the decision day")
	}
	// the initial point of a night calendar starts at the evening before the first bar's day (Friday: Monday's night)
	if got[0].EffectMS != testCalMS(t, rollTZ, "2024-03-01 21:00") {
		t.Fatalf("initial effect = %d", got[0].EffectMS)
	}
}

func TestDeriveRollsAroundTheClock(t *testing.T) {
	day := int64(86400000)
	base := int64(1_709_510_400_000) // 2024-03-04 00:00 UTC
	a, b := rollIns(1, "BTCUSDT-0329", "2024-03-29"), rollIns(2, "BTCUSDT-0628", "2024-06-28")
	var ab, bb []RollBar
	for i := 0; i < 5; i++ {
		ab = append(ab, RollBar{DayMS: base + int64(i)*day, Close: 100, Volume: 100, OI: 100})
		bb = append(bb, RollBar{DayMS: base + int64(i)*day, Close: 110, Volume: float64(10 + 100*i), OI: float64(10 + 100*i)})
	}
	got := mustDerive(t, calendar.FullDay, []RollContract{{Ins: a, Bars: ab}, {Ins: b, Bars: bb}}, RollRule{})
	if len(got) != 2 || got[0].EffectMS != base || got[1].DecisionMS != base+day || got[1].EffectMS != base+2*day {
		t.Fatalf("24x7 derivation = %+v", got)
	}
}

// TestDeriveRollsPrefixStable proves the point-in-time property: deriving from the data up to a day D gives
// exactly the switches decided up to D of a derivation from more data.
func TestDeriveRollsPrefixStable(t *testing.T) {
	days := rollDays(t, 70)
	rng := rand.New(rand.NewSource(7))
	insList := []*Instrument{
		rollIns(1, "rb2403", "2024-03-29"), rollIns(2, "rb2404", "2024-04-15"),
		rollIns(3, "rb2405", "2024-05-15"), rollIns(4, "rb2406", "2024-06-14"), rollIns(5, "rb2407", ""),
	}
	var full []RollContract
	for i, ins := range insList {
		var bars []RollBar
		for d, ms := range days {
			if d < i*5 || (i == 1 && d >= 30 && d < 33) { // listed later, one halted stretch
				continue
			}
			oi := rng.Float64() * 1000
			if i == 4 && d%7 == 0 {
				oi = 0
			}
			bars = append(bars, RollBar{DayMS: ms, Close: 100 + rng.Float64()*10, Volume: rng.Float64() * 1000, OI: oi})
		}
		full = append(full, RollContract{Ins: ins, Bars: bars})
	}
	rules := []RollRule{
		{}, {LeadDays: 2}, {LeadDays: 3, ExpiryDays: 3}, {ExpiryDays: 5}, {Rank: 2}, {Rank: 3, LeadDays: 2},
		{Kind: RollKindCalendar}, {Kind: RollKindCalendar, Rank: 2, ExpiryDays: 3},
	}
	cal := rollCal(t)
	for _, rule := range rules {
		want := mustDerive(t, cal, full, rule)
		if len(want) < 2 {
			t.Fatalf("rule %+v: only %d switches, the data does not exercise rolls", rule, len(want))
		}
		for cut := 0; cut < len(days); cut++ {
			var part []RollContract
			for _, c := range full {
				cp := RollContract{Ins: c.Ins}
				for _, b := range c.Bars {
					if b.DayMS <= days[cut] {
						cp.Bars = append(cp.Bars, b)
					}
				}
				part = append(part, cp)
			}
			var wantPrefix []RollSwitch
			for _, s := range want {
				if s.DecisionMS <= days[cut] {
					wantPrefix = append(wantPrefix, s)
				}
			}
			got := mustDerive(t, cal, part, rule)
			if !reflect.DeepEqual(got, wantPrefix) {
				t.Fatalf("rule %+v cut at day %d: got %d switches, want %d\n got=%v\nwant=%v", rule, cut, len(got), len(wantPrefix), rollSyms(got), rollSyms(wantPrefix))
			}
		}
	}
	// deterministic: the order of the input does not matter
	rev := append([]RollContract(nil), full...)
	for i, j := 0, len(rev)-1; i < j; i, j = i+1, j-1 {
		rev[i], rev[j] = rev[j], rev[i]
	}
	if a, b := mustDerive(t, cal, full, RollRule{LeadDays: 2}), mustDerive(t, cal, rev, RollRule{LeadDays: 2}); !reflect.DeepEqual(a, b) {
		t.Fatal("the result depends on the order of the contracts")
	}
}

func TestRollPointsStitchContinuousSeries(t *testing.T) {
	days := rollDays(t, 8)
	a, b, c := rollIns(1, "rb2403", "2024-03-29"), rollIns(2, "rb2405", "2024-05-15"), rollIns(3, "rb2407", "2024-07-15")
	switches := []RollSwitch{
		{DecisionMS: days[0], EffectMS: rollOpen(t, days[0]), To: a, ToClose: 100, Reason: RollReasonInitial},
		{DecisionMS: days[3], EffectMS: rollOpen(t, days[4]), From: a, To: b, FromClose: 100, ToClose: 110, Reason: RollReasonLead},
		{DecisionMS: days[6], EffectMS: rollOpen(t, days[7]), From: b, To: c, FromClose: 121, ToClose: 110, Reason: RollReasonLead},
	}
	pts := RollPoints(switches, nil)
	if len(pts) != 3 || pts[0].Factor != 1 || pts[0].SubID != 1 || pts[0].Ins != a || pts[0].Share != 1 ||
		!adjNear(pts[1].Factor, 100.0/110) || pts[1].SubID != 2 || !adjNear(pts[2].Factor, 100.0/110*121/110) || pts[2].Ins != c {
		t.Fatalf("points = %+v", pts)
	}
	if rest := RollPoints(switches[1:], &pts[0]); len(rest) != 2 || !adjNear(rest[0].Factor, pts[1].Factor) || !adjNear(rest[1].Factor, pts[2].Factor) {
		t.Fatalf("points extending a stored table = %+v", rest)
	}

	line := NewFactorLine(100, pts)
	if !line.Continuous() {
		t.Fatal("the roll table is a continuous line")
	}
	raw := func(ins *Instrument, day int, close float64) *DataSeries {
		return &DataSeries{Sid: ins.ID, Ins: ins, TimeMS: rollOpen(t, days[day]), TimeFrame: "1h", Values: map[string]any{"close": close, "volume": 7.0, "oi": 5.0}}
	}
	// the contracts' raw bars on the days they are traded; the roll days' prices connect after adjustment
	rows := []*DataSeries{raw(a, 3, 100), raw(b, 4, 112), raw(b, 6, 121), raw(c, 7, 111)}
	closeOf := func(rows []*DataSeries, i int) float64 { v, _ := rows[i].FloatValue("close"); return v }

	post := line.Adjust(rows, core.AdjBehind, 0)
	if !adjNear(closeOf(post, 0), 100) || !adjNear(closeOf(post, 1), 112*100/110.0) || !adjNear(closeOf(post, 2), 121*100/110.0) ||
		!adjNear(closeOf(post, 3), 111*100.0/110*121/110) {
		t.Fatalf("post-adjusted closes = %v %v %v %v", closeOf(post, 0), closeOf(post, 1), closeOf(post, 2), closeOf(post, 3))
	}
	// the roll closes meet: B's close on the decision day (110) in A's space equals A's close (100)
	if v, _ := post[0].FloatValue("volume"); v != 7 {
		t.Fatalf("volume changed by a roll: %v", v)
	}
	if v, _ := post[0].FloatValue("oi"); v != 5 {
		t.Fatalf("oi changed by a roll: %v", v)
	}
	anchor := rollOpen(t, days[7])
	pre := line.Adjust(rows, core.AdjFront, anchor)
	last := pts[2].Factor
	if !adjNear(closeOf(pre, 3), 111) || !adjNear(closeOf(pre, 0), 100/last) || !adjNear(closeOf(pre, 2), 121*pts[1].Factor/last) {
		t.Fatalf("pre-adjusted closes = %v %v %v %v", closeOf(pre, 0), closeOf(pre, 1), closeOf(pre, 2), closeOf(pre, 3))
	}
	// pre: B's decision-day close (110) times its factor ratio equals the last close of A scaled to the same space
	if !adjNear(110*pts[1].Factor/last, 100/last) {
		t.Fatal("the roll is not continuous in the pre-adjusted space")
	}
	if line.At(rollOpen(t, days[4])-1).SubID != 1 || line.At(rollOpen(t, days[4])).SubID != 2 {
		t.Fatal("the contract in effect changes at the effect time")
	}
}
