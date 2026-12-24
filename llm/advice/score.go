package advice

// Scored is one judged decision. PnL is the realized result the caller attributes to following it:
// positive means the decision was right.
type Scored struct {
	Confidence float64
	PnL        float64
}

// Bucket is one tenth of the confidence range; the last one includes 1.
type Bucket struct {
	Low, High      float64
	Count, Hits    int
	MeanConfidence float64
	HitRate        float64
}

// Report summarizes how confidence matched outcomes. Ratios of a small sample say little; check Samples
// before showing them.
type Report struct {
	Samples int // decisions counted
	Skipped int // decisions with a confidence outside [0,1] or a non-finite result
	Hits    int
	HitRate float64
	Brier   float64 // mean squared error of confidence against hit (1) or miss (0)
	Buckets [10]Bucket
}

// Score computes hit rate, calibration and Brier score.
func Score(items []Scored) Report {
	var r Report
	for i := range r.Buckets {
		r.Buckets[i].Low, r.Buckets[i].High = float64(i)/10, float64(i+1)/10
	}
	for _, it := range items {
		if !(it.Confidence >= 0 && it.Confidence <= 1) || !finite(it.PnL) {
			r.Skipped++
			continue
		}
		b := &r.Buckets[min(int(it.Confidence*10), 9)]
		hit := 0.0
		if it.PnL > 0 {
			hit = 1
			r.Hits++
			b.Hits++
		}
		r.Samples++
		b.Count++
		b.MeanConfidence += it.Confidence
		r.Brier += (it.Confidence - hit) * (it.Confidence - hit)
	}
	if r.Samples > 0 {
		r.HitRate = float64(r.Hits) / float64(r.Samples)
		r.Brier /= float64(r.Samples)
	}
	for i := range r.Buckets {
		if b := &r.Buckets[i]; b.Count > 0 {
			b.MeanConfidence /= float64(b.Count)
			b.HitRate = float64(b.Hits) / float64(b.Count)
		}
	}
	return r
}
