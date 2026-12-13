package derive

// Reference copy of the string-dispatch evaluator, kept only to prove the
// opcode evaluator is bit-identical.

import (
	"math"

	"github.com/banbox/banbot/pkg/stats"
)

// refEvaluator holds one stream's state. Eval and its result slice are reusable.
type refEvaluator struct {
	program *Program
	slots   []float64
	results []float64
	windows []refRolling
}

func newRefEvaluator(p *Program) *refEvaluator {
	e := &refEvaluator{p, make([]float64, len(p.ops)), make([]float64, len(p.results)), make([]refRolling, len(p.ops))}
	for i, op := range p.ops {
		if op.Window > 0 {
			e.windows[i] = refNewRolling(op)
		}
	}
	return e
}

// Eval expects one projection per leg in Program.Fields order. When OHLC
// is enabled, bars receives the approximate synthetic OHLC.
func (e *refEvaluator) Eval(legs [][]float64, bars *[4]float64) []float64 {
	p := e.program
	if p.ohlcEnd > 0 {
		var values [4]float64
		for i := 0; i < 3; i++ {
			e.run(p.ohlcEnd, legs, i)
			values[i] = e.slots[p.results[0]]
		}
		e.run(len(p.ops), legs, -1)
		values[3] = e.slots[p.results[0]]
		if bars != nil {
			hi, lo := values[0], values[0]
			for _, value := range values[1:] {
				hi, lo = extreme(hi, value, true), extreme(lo, value, false)
			}
			*bars = [4]float64{values[0], hi, lo, values[3]}
		}
	} else {
		e.run(len(p.ops), legs, -1)
	}
	for i, slot := range p.results {
		e.results[i] = e.slots[slot]
	}
	return e.results
}

func (e *refEvaluator) run(end int, legs [][]float64, component int) {
	for i, op := range e.program.ops[:end] {
		switch op.Op {
		case "read":
			ref := e.program.inputs[op.Input]
			field := ref.Field
			if component >= 0 {
				field = e.program.ohlcInputs[op.Input][component]
			}
			e.slots[i] = legs[ref.Leg][field]
		case "number":
			e.slots[i] = op.Number
		default:
			if op.Window > 0 {
				x := e.slots[op.Args[0]]
				var y float64
				if len(op.Args) == 2 {
					y = e.slots[op.Args[1]]
				}
				e.slots[i] = e.windows[i].push(op.Op, x, y)
			} else {
				e.slots[i] = refPointwise(op, e.slots)
			}
		}
	}
}

func refPointwise(op instruction, slots []float64) float64 {
	a := slots[op.Args[0]]
	switch op.Op {
	case "if":
		if math.IsNaN(a) {
			return a
		}
		if a != 0 {
			return slots[op.Args[1]]
		}
		return slots[op.Args[2]]
	case "nz":
		if math.IsNaN(a) {
			return slots[op.Args[1]]
		}
		return a
	case "min", "max", "mean", "sum":
		for _, slot := range op.Args[1:] {
			if op.Op == "min" || op.Op == "max" {
				a = extreme(a, slots[slot], op.Op == "max")
			} else {
				a += slots[slot]
			}
		}
		if op.Op == "mean" {
			a /= float64(len(op.Args))
		}
		return a
	}
	if math.IsNaN(a) {
		return a
	}
	switch op.Op {
	case "neg":
		return -a
	case "!":
		return truth(a == 0)
	case "abs":
		return math.Abs(a)
	case "log":
		return math.Log(a)
	case "exp":
		return math.Exp(a)
	case "sqrt":
		return math.Sqrt(a)
	case "sign":
		return truth(a > 0) - truth(a < 0)
	}
	b := slots[op.Args[1]]
	if math.IsNaN(b) {
		return b
	}
	switch op.Op {
	case "+":
		return a + b
	case "-":
		return a - b
	case "*":
		return a * b
	case "/":
		return a / b
	case "^":
		return math.Pow(a, b)
	case "==":
		return truth(a == b)
	case "!=":
		return truth(a != b)
	case ">":
		return truth(a > b)
	case ">=":
		return truth(a >= b)
	case "<":
		return truth(a < b)
	case "<=":
		return truth(a <= b)
	case "&&":
		return truth(a != 0 && b != 0)
	case "||":
		return truth(a != 0 || b != 0)
	case "clip":
		return extreme(extreme(a, b, true), slots[op.Args[2]], false)
	}
	panic("invalid derived instruction: " + op.Op)
}

type refRolling struct {
	size, pos, valid  int
	count             int64
	changeX, changeY  int64
	ring              []sample
	sum, meanX, meanY float64
	m2X, m2Y, co      float64
	ema               float64
	deque             []extremePoint
	head, length      int
}

func refNewRolling(op instruction) refRolling {
	r := refRolling{size: op.Window}
	if op.Op != "ema" {
		r.ring = make([]sample, op.Window)
	}
	if op.Op == "highest" || op.Op == "lowest" {
		r.deque = make([]extremePoint, op.Window)
	}
	return r
}

func (r *refRolling) push(op string, x, y float64) float64 {
	if op == "ema" {
		return r.pushEMA(x)
	}
	current := sample{x, y}
	old := r.ring[r.pos]
	moments := op == "std" || op == "zscore" || op == "corr" || op == "beta"
	r.count++
	if moments {
		previous := r.ring[(r.pos+r.size-1)%r.size]
		if x != previous.x {
			r.changeX = r.count
		}
		if y != previous.y {
			r.changeY = r.count
		}
	}
	r.ring[r.pos] = current
	r.pos = (r.pos + 1) % r.size
	full := r.count > int64(r.size)
	switch op {
	case "lag", "delta", "ret":
		if !full {
			return math.NaN()
		}
		switch op {
		case "lag":
			return old.x
		case "delta":
			return x - old.x
		default:
			return x/old.x - 1
		}
	}
	if len(r.deque) != 0 {
		return r.pushExtreme(op == "highest", x, old.x, full)
	}
	if full && stats.IsFinite(old.x) && stats.IsFinite(old.y) {
		r.remove(old, moments)
	}
	if stats.IsFinite(x) && stats.IsFinite(y) {
		r.add(current, moments)
	}
	// Rebuild periodically to bound floating-point drift from subtraction.
	if full && r.pos == 0 {
		r.valid, r.sum, r.meanX, r.meanY, r.m2X, r.m2Y, r.co = 0, 0, 0, 0, 0, 0, 0
		for _, v := range r.ring {
			if stats.IsFinite(v.x) && stats.IsFinite(v.y) {
				r.add(v, moments)
			}
		}
	}
	if r.valid < r.size {
		return math.NaN()
	}
	if moments {
		// Removal can leave rounding residue when a window becomes flat.
		first := r.count - int64(r.size) + 1
		if r.changeX <= first {
			r.meanX, r.m2X, r.co = x, 0, 0
		}
		if r.changeY <= first {
			r.meanY, r.m2Y, r.co = y, 0, 0
		}
	}
	switch op {
	case "ma":
		return r.sum / float64(r.size)
	case "tsum":
		return r.sum
	case "std":
		return math.Sqrt(max(0, r.m2X) / float64(r.size))
	case "zscore":
		if r.m2X > 0 {
			return (x - r.meanX) / math.Sqrt(r.m2X/float64(r.size))
		}
	case "corr":
		if r.m2X > 0 && r.m2Y > 0 {
			return r.co / (math.Sqrt(r.m2X) * math.Sqrt(r.m2Y))
		}
	case "beta":
		if r.m2Y > 0 {
			return r.co / r.m2Y
		}
	}
	return math.NaN()
}

func (r *refRolling) add(v sample, moments bool) {
	r.valid++
	if !moments {
		r.sum += v.x
		return
	}
	dx, dy := v.x-r.meanX, v.y-r.meanY
	r.meanX += dx / float64(r.valid)
	r.meanY += dy / float64(r.valid)
	r.m2X += dx * (v.x - r.meanX)
	r.m2Y += dy * (v.y - r.meanY)
	r.co += dx * (v.y - r.meanY)
}

func (r *refRolling) remove(v sample, moments bool) {
	r.valid--
	if r.valid == 0 {
		r.sum, r.meanX, r.meanY, r.m2X, r.m2Y, r.co = 0, 0, 0, 0, 0, 0
		return
	}
	if !moments {
		r.sum -= v.x
		return
	}
	dx, dy := v.x-r.meanX, v.y-r.meanY
	r.meanX -= dx / float64(r.valid)
	r.meanY -= dy / float64(r.valid)
	r.m2X -= dx * (v.x - r.meanX)
	r.m2Y -= dy * (v.y - r.meanY)
	r.co -= dx * (v.y - r.meanY)
}

func (r *refRolling) pushEMA(x float64) float64 {
	if !stats.IsFinite(x) {
		r.valid, r.ema = 0, 0
		return math.NaN()
	}
	if r.valid < r.size {
		r.valid++
		r.ema += (x - r.ema) / float64(r.valid)
		if r.valid < r.size {
			return math.NaN()
		}
	} else {
		r.ema += (x - r.ema) * (2 / float64(r.size+1))
	}
	return r.ema
}

func (r *refRolling) pushExtreme(high bool, x, old float64, full bool) float64 {
	if full && stats.IsFinite(old) {
		r.valid--
	}
	if r.length > 0 && r.deque[r.head].index <= r.count-int64(r.size) {
		r.head = (r.head + 1) % r.size
		r.length--
	}
	if stats.IsFinite(x) {
		r.valid++
		for r.length > 0 {
			tail := r.deque[(r.head+r.length-1)%r.size].value
			if high && tail > x || !high && tail < x {
				break
			}
			r.length--
		}
		r.deque[(r.head+r.length)%r.size] = extremePoint{r.count, x}
		r.length++
	}
	if r.valid < r.size {
		return math.NaN()
	}
	return r.deque[r.head].value
}
