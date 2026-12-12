package stat

import (
	"context"
	"errors"
	"math"
	"math/rand"
)

func afmlFinite(x float64) bool { return !math.IsNaN(x) && !math.IsInf(x, 0) }

// EventSpan uses inclusive bar indices, matching the source indicator matrix.
// Spans and labels are research outcomes: never feed their future End into inference.
type EventSpan struct{ Start, End int }

func ValidateSpans(barCount int, spans []EventSpan) error {
	if barCount <= 0 || len(spans) == 0 {
		return errors.New("stat: empty event sample")
	}
	for _, s := range spans {
		if s.Start < 0 || s.End < s.Start || s.End >= barCount {
			return errors.New("stat: invalid event span")
		}
	}
	return nil
}

// EventUniqueness returns mean reciprocal concurrency over each event's lifespan
// (AFML 4.3/4.4). No dense bars-by-events indicator matrix is required.
func EventUniqueness(barCount int, spans []EventSpan) ([]float64, error) {
	if err := ValidateSpans(barCount, spans); err != nil {
		return nil, err
	}
	diff := make([]int, barCount+1)
	for _, s := range spans {
		diff[s.Start]++
		diff[s.End+1]--
	}
	concurrent := 0
	prefix := make([]float64, barCount+1)
	for i := 0; i < barCount; i++ {
		concurrent += diff[i]
		prefix[i+1] = prefix[i]
		if concurrent > 0 {
			prefix[i+1] += 1 / float64(concurrent)
		}
	}
	out := make([]float64, len(spans))
	for i, s := range spans {
		out[i] = (prefix[s.End+1] - prefix[s.Start]) / float64(s.End-s.Start+1)
	}
	return out, nil
}

// SequentialBootstrap samples event indices with replacement using marginal
// average uniqueness (snippet 4.5); a local seeded RNG makes runs reproducible.
func SequentialBootstrap(barCount int, spans []EventSpan, draws int, seed int64) ([]int, error) {
	return SequentialBootstrapContext(context.Background(), barCount, spans, draws, seed)
}

// SequentialBootstrapContext permits bounded cancellation inside the costly
// candidate/path scans; the ordinary wrapper retains its seeded output.
func SequentialBootstrapContext(ctx context.Context, barCount int, spans []EventSpan, draws int, seed int64) ([]int, error) {
	if ctx == nil {
		return nil, errors.New("stat: nil bootstrap context")
	}
	if err := ValidateSpans(barCount, spans); err != nil {
		return nil, err
	}
	if draws < 1 {
		return nil, errors.New("stat: bootstrap draws must be positive")
	}
	rng := rand.New(rand.NewSource(seed))
	counts := make([]int, barCount)
	weights := make([]float64, len(spans))
	out := make([]int, 0, draws)
	for len(out) < draws {
		if err := ctx.Err(); err != nil {
			return nil, context.Cause(ctx)
		}
		total := 0.
		for i, s := range spans {
			if err := ctx.Err(); err != nil {
				return nil, context.Cause(ctx)
			}
			w := 0.
			for t := s.Start; t <= s.End; t++ {
				if (t-s.Start)%1024 == 0 {
					if err := ctx.Err(); err != nil {
						return nil, context.Cause(ctx)
					}
				}
				w += 1 / float64(counts[t]+1)
			}
			weights[i] = w / float64(s.End-s.Start+1)
			total += weights[i]
		}
		draw := rng.Float64() * total
		selected := len(spans) - 1
		for i, w := range weights {
			draw -= w
			if draw < 0 {
				selected = i
				break
			}
		}
		out = append(out, selected)
		for t := spans[selected].Start; t <= spans[selected].End; t++ {
			counts[t]++
		}
	}
	return out, nil
}
