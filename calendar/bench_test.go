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
	g := c.Bind(secMS(tf))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		s, e, _ := g.Bucket(ts[i&4095])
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
			g := c.Bind(secMS(tc.tf))
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				t := ts[i&4095]
				n, _ := g.Between(min(t, ts[0]), max(t, ts[0]))
				benchSink += int64(n)
			}
		})
	}
}

func BenchmarkStartOfBars(b *testing.B) {
	c := cnFut(b, 1590)
	end := c.segs[len(c.segs)-1].end
	g := c.Bind(secMS(m5))
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		s, _ := g.StartOf(end, 1+i&1023)
		benchSink += s
	}
}

// BenchmarkGrid measures the bound per-bar calls the data path makes: Full is the inlined epoch path, Session
// the index path with the index resolved once by Bind.
func BenchmarkGrid(b *testing.B) {
	sess := aShare(b)
	sessTS := benchTS(sess)
	full := fullTS()
	for _, f := range []struct {
		name string
		cal  *Calendar
		ts   []int64
	}{{"Full", FullDay, full}, {"Nil", nil, full}, {"Session", sess, sessTS}} {
		for _, tc := range []struct {
			name string
			ms   int64
		}{{"1m", 60_000}, {"1h", 3_600_000}, {"1d", msDay}} {
			g := f.cal.Bind(tc.ms)
			name := f.name + "/" + tc.name + "/"
			b.Run(name+"Align", func(b *testing.B) {
				b.ReportAllocs()
				for i := 0; i < b.N; i++ {
					benchSink += g.Align(f.ts[i&4095])
				}
			})
			b.Run(name+"BarEnd", func(b *testing.B) {
				b.ReportAllocs()
				for i := 0; i < b.N; i++ {
					benchSink += g.BarEnd(g.Align(f.ts[i&4095]))
				}
			})
			b.Run(name+"Next", func(b *testing.B) {
				b.ReportAllocs()
				for i := 0; i < b.N; i++ {
					benchSink += g.Next(g.Align(f.ts[i&4095]))
				}
			})
			b.Run(name+"Slot", func(b *testing.B) {
				b.ReportAllocs()
				for i := 0; i < b.N; i++ {
					s, e := g.Slot(0, f.ts[i&4095])
					benchSink += s + e
				}
			})
			b.Run(name+"Count", func(b *testing.B) {
				b.ReportAllocs()
				for i := 0; i < b.N; i++ {
					t := f.ts[i&4095]
					benchSink += int64(g.Count(t, t+10*tc.ms))
				}
			})
		}
	}
}

// BenchmarkBind is the cost of resolving a grid once.
func BenchmarkBind(b *testing.B) {
	c := aShare(b)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		benchSink += c.Bind(3_600_000).TF()
	}
}
