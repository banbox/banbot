package calendar

import "testing"

var benchSink int64

// benchTS yields timestamps spread over 2024 trading time so that lookups do not hit one cache line.
func benchTS(c *Calendar) []int64 {
	ts := make([]int64, 0, 4096)
	for i := 0; len(ts) < cap(ts); i++ {
		s := c.segs[(i*37)%len(c.segs)]
		ts = append(ts, s.start+int64(i*7919)%(s.end-s.start))
	}
	return ts
}

func fullTS() []int64 {
	ts := make([]int64, 4096)
	for i := range ts {
		ts[i] = 1704067200000 + int64(i)*7919*1000
	}
	return ts
}

// BenchmarkRawEpochAlign is the baseline: the epoch floor FullDay.Bucket has to match.
func BenchmarkRawEpochAlign(b *testing.B) {
	ts := fullTS()
	tf := int64(h1) * 1000
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		t := ts[i&4095]
		s := t / tf * tf
		benchSink += s + tf
	}
}

func benchBucket(b *testing.B, c *Calendar, tf int, ts []int64) {
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		s, e, _ := c.Bucket(tf, ts[i&4095])
		benchSink += s + e
	}
}

func BenchmarkBucketFullDay(b *testing.B) {
	ts := fullTS()
	for _, tc := range []struct {
		name string
		tf   int
	}{{"1m", m1}, {"1h", h1}, {"1d", d1}, {"1w", w1}} {
		b.Run(tc.name, func(b *testing.B) { benchBucket(b, FullDay, tc.tf, ts) })
	}
}

func BenchmarkBucketSession(b *testing.B) {
	for _, f := range []struct {
		name string
		cal  *Calendar
	}{{"lunch", aShare(b)}, {"night", cnFut(b, 1590)}} {
		ts := benchTS(f.cal)
		for _, tc := range []struct {
			name string
			tf   int
		}{{"1m", m1}, {"5m", m5}, {"1h", h1}, {"1d", d1}, {"1w", w1}, {"1M", mo1}} {
			b.Run(f.name+"/"+tc.name, func(b *testing.B) { benchBucket(b, f.cal, tc.tf, ts) })
		}
	}
}

func BenchmarkBarsBetween(b *testing.B) {
	c := cnFut(b, 1590)
	ts := benchTS(c)
	for _, tc := range []struct {
		name string
		tf   int
	}{{"5m", m5}, {"1d", d1}, {"1w", w1}} {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				t := ts[i&4095]
				n, _ := c.BarsBetween(tc.tf, min(t, ts[0]), max(t, ts[0]))
				benchSink += int64(n)
			}
		})
	}
}

func BenchmarkStartOfBars(b *testing.B) {
	c := cnFut(b, 1590)
	end := c.segs[len(c.segs)-1].end
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		s, _ := c.StartOfBars(m5, end, 1+i&1023)
		benchSink += s
	}
}
