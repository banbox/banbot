package derive

import (
	"math"
	"unsafe"

	"github.com/banbox/banbot/orm"
)

// Aligner accepts closed bars in close-time order. A later timestamp
// finalizes the single pending timestamp before its values can be observed.
type Aligner struct {
	eval      *Evaluator
	fill      FillPolicy
	legs      []legState
	inputs    [][]float64
	timeMS    int64
	endMS     int64
	finalized int64
	hasFinal  bool
	received  int
}

type legState struct {
	values []float64
	has    bool
	fresh  bool
	warm   bool
}

func (p *Program) NewAligner(fill FillPolicy) *Aligner {
	a := &Aligner{eval: p.NewEvaluator(), fill: fill, legs: make([]legState, p.NumLegs()), inputs: make([][]float64, p.NumLegs())}
	for i := range a.legs {
		a.legs[i].values = make([]float64, len(p.legs[i].Fields))
		a.inputs[i] = a.legs[i].values
	}
	return a
}

// Push returns up to two rows and whether the closed bar arrived late.
// The caller supplies reusable output storage.
func (a *Aligner) Push(leg int, row *orm.DataSeries, out *[2]orm.DataSeries) (n int, late bool) {
	if !row.Closed {
		return 0, false
	}
	if a.hasFinal && row.TimeMS <= a.finalized || a.received > 0 && row.TimeMS < a.timeMS {
		return 0, true
	}
	if a.received > 0 && row.TimeMS > a.timeMS && a.finish(&out[n]) {
		n++
	}
	if a.received == 0 {
		a.timeMS, a.endMS = row.TimeMS, row.EndMS
	}
	state := &a.legs[leg]
	if state.fresh {
		return n, false
	}
	a.endMS = max(a.endMS, row.EndMS)
	state.has, state.fresh, state.warm = true, true, row.IsWarmUp
	for i, field := range a.eval.program.legs[leg].Fields {
		value, ok := row.FloatValueNonNull(field)
		if !ok {
			value = math.NaN()
		}
		state.values[i] = value
	}
	a.received++
	if a.received == len(a.legs) && a.finish(&out[n]) {
		n++
	}
	return n, false
}

// Flush closes a pending bar at or before the visible close boundary.
func (a *Aligner) Flush(visibleMS int64, out *orm.DataSeries) bool {
	return a.received > 0 && a.endMS <= visibleMS && a.finish(out)
}

func (a *Aligner) finish(out *orm.DataSeries) bool {
	stale := len(a.legs) - a.received
	emit := stale == 0 || a.fill == FillFFill
	warm := false
	for i := range a.legs {
		leg := &a.legs[i]
		emit = emit && leg.has
		warm = warm || leg.warm
		leg.fresh = false
	}
	a.finalized, a.hasFinal, a.received = a.timeMS, true, 0
	if !emit {
		return false
	}
	p := a.eval.program
	var bars [4]float64
	results := a.eval.Eval(a.inputs, &bars)
	size := len(results) + 1
	if p.ohlcEnd != 0 {
		size += 5
	}
	// One backing array boxes every float of the row; the map keeps its
	// exact capacity so inserts never rehash.
	boxes := make([]float64, size)
	values := make(map[string]any, size)
	for i, value := range results {
		boxes[i] = value
		values[p.names[i]] = boxFloat(&boxes[i])
	}
	if p.ohlcEnd != 0 {
		n := len(results)
		copy(boxes[n:], []float64{bars[0], bars[1], bars[2], bars[3], 0})
		for i, key := range ohlcKeys {
			values[key] = boxFloat(&boxes[n+i])
		}
	}
	values["stale"] = stale
	*out = orm.DataSeries{TimeMS: a.timeMS, EndMS: a.endMS, IsWarmUp: warm, Closed: true, Values: values}
	return true
}

// ohlcKeys is the synthetic OHLC output key order; volume is always 0.
var ohlcKeys = [5]string{"open", "high", "low", "close", "volume"}

var float64Type = func() unsafe.Pointer {
	var v any = float64(0)
	return (*[2]unsafe.Pointer)(unsafe.Pointer(&v))[0]
}()

// boxFloat returns *p as an interface without a per-value allocation: the
// interface points into the caller's backing array. The array must not be
// written afterwards.
func boxFloat(p *float64) any {
	var v any
	e := (*[2]unsafe.Pointer)(unsafe.Pointer(&v))
	e[0], e[1] = float64Type, unsafe.Pointer(p)
	return v
}
