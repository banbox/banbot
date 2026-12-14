package calendar

import (
	"testing"
	"time"
)

const (
	m1  = 60
	m5  = 300
	m30 = 1800
	h1  = 3600
	h2  = 7200
	h4  = 14400
	d1  = secsDay
	w1  = secsWeek
	mo1 = secsMonth
)

// at parses "2006-01-02 15:04[:05]" in tz to UTC ms.
func at(tz, s string) int64 {
	loc, err := time.LoadLocation(tz)
	if err != nil {
		panic(err)
	}
	layout := "2006-01-02 15:04"
	if len(s) > len(layout) {
		layout = "2006-01-02 15:04:05"
	}
	t, err := time.ParseInLocation(layout, s, loc)
	if err != nil {
		panic(err)
	}
	return t.UnixMilli()
}

func show(tz string, ms int64) string {
	loc, _ := time.LoadLocation(tz)
	return time.UnixMilli(ms).In(loc).Format("2006-01-02 15:04:05.000")
}

const (
	tzSH = "Asia/Shanghai"
	tzHK = "Asia/Hong_Kong"
	tzNY = "America/New_York"
)

var cnHolidays = []int32{20240101, 20240209, 20240212, 20240213, 20240214, 20240215, 20240216,
	20240404, 20240405, 20240501, 20240502, 20240503, 20240610, 20240916, 20240917,
	20241001, 20241002, 20241003, 20241004, 20241007}

func mustTpl(t testing.TB, spec TemplateSpec, opt *Options) *Calendar {
	t.Helper()
	c, err := NewFromTemplates(spec, opt)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// aShare: 09:30-11:30, 13:00-15:00 with a lunch break.
func aShare(t testing.TB) *Calendar {
	return mustTpl(t, TemplateSpec{
		Sessions: []Template{{Kind: KindRegular, Start: 570, End: 690}, {Kind: KindRegular, Start: 780, End: 900}},
		TZ:       tzSH, From: 20240101, To: 20241231, Holidays: cnHolidays,
	}, nil)
}

// hk: 09:30-12:00, 13:00-16:00; 2024-12-24 closes at noon.
func hk(t testing.TB) *Calendar {
	return mustTpl(t, TemplateSpec{
		Sessions: []Template{{Kind: KindRegular, Start: 570, End: 720}, {Kind: KindRegular, Start: 780, End: 960}},
		TZ:       tzHK, From: 20241201, To: 20241231, Holidays: []int32{20241225, 20241226},
		EarlyClose: map[int32]int{20241224: 720},
	}, nil)
}

var usSpec = TemplateSpec{
	Sessions: []Template{
		{Kind: KindPre, Start: 240, End: 570},
		{Kind: KindRegular, Start: 570, End: 960},
		{Kind: KindPost, Start: 960, End: 1200},
	},
	TZ: tzNY, From: 20240101, To: 20241231,
	Holidays:   []int32{20240101, 20240115, 20240219, 20240329, 20240527, 20240619, 20240704, 20240902, 20241128, 20241225},
	EarlyClose: map[int32]int{20241129: 780},
}

func us(t testing.TB) *Calendar { return mustTpl(t, usSpec, nil) }

// cnFut: night 21:00-23:00, day 09:00-10:15, 10:30-11:30, 13:30-15:00.
func cnFut(t testing.TB, nightEnd int) *Calendar {
	return mustTpl(t, TemplateSpec{
		Sessions: []Template{
			{Kind: KindNight, Start: 1260, End: nightEnd},
			{Kind: KindRegular, Start: 540, End: 615},
			{Kind: KindRegular, Start: 630, End: 690},
			{Kind: KindRegular, Start: 810, End: 900},
		},
		TZ: tzSH, From: 20240101, To: 20241231, Holidays: cnHolidays,
	}, nil)
}

type bucketCase struct {
	tf         int
	ts         string
	start, end string // empty start: ok=false
}

func checkBuckets(t *testing.T, c *Calendar, tz string, cases []bucketCase) {
	t.Helper()
	for _, tc := range cases {
		s, e, ok := c.Bind(secMS(tc.tf)).Bucket(at(tz, tc.ts))
		if tc.start == "" {
			if ok {
				t.Errorf("Bucket(%d, %s) = %s..%s, want ok=false", tc.tf, tc.ts, show(tz, s), show(tz, e))
			}
			continue
		}
		if !ok || s != at(tz, tc.start) || e != at(tz, tc.end) {
			t.Errorf("Bucket(%d, %s) = %s..%s ok=%v, want %s..%s", tc.tf, tc.ts, show(tz, s), show(tz, e), ok, tc.start, tc.end)
		}
	}
}

// secMS converts a timeframe in seconds to the milliseconds Bind takes.
func secMS(secs int) int64 { return int64(secs) * 1000 }
