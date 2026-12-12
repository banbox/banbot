package derive

import "math"

// Evaluator holds one stream's state. Eval and its result slice are reusable.
type Evaluator struct {
	program *Program
	slots   []float64
	results []float64
	windows []rolling
}

func (p *Program) NewEvaluator() *Evaluator {
	e := &Evaluator{p, make([]float64, len(p.ops)), make([]float64, len(p.results)), make([]rolling, len(p.ops))}
	for i, op := range p.ops {
		if op.Window > 0 {
			e.windows[i] = newRolling(op)
		}
	}
	return e
}

// Eval expects one projection per leg in Program.Fields order. When OHLC
// is enabled, bars receives the approximate synthetic OHLC.
func (e *Evaluator) Eval(legs [][]float64, bars *[4]float64) []float64 {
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

func (e *Evaluator) run(end int, legs [][]float64, component int) {
	p := e.program
	slots := e.slots
	for i := range p.ops[:end] {
		op := &p.ops[i]
		switch op.code {
		case opRead:
			ref := p.inputs[op.Input]
			field := ref.Field
			if component >= 0 {
				field = p.ohlcInputs[op.Input][component]
			}
			slots[i] = legs[ref.Leg][field]
		case opNumber:
			slots[i] = op.Number
		default:
			if op.Window > 0 {
				x := slots[op.Args[0]]
				var y float64
				if len(op.Args) == 2 {
					y = slots[op.Args[1]]
				}
				slots[i] = e.windows[i].push(op.code, x, y)
			} else {
				slots[i] = pointwise(op, slots)
			}
		}
	}
}

func truth(v bool) float64 {
	if v {
		return 1
	}
	return 0
}

func extreme(a, b float64, high bool) float64 {
	if math.IsNaN(a) || math.IsNaN(b) {
		return math.NaN()
	}
	if high {
		return math.Max(a, b)
	}
	return math.Min(a, b)
}

func pointwise(op *instruction, slots []float64) float64 {
	a := slots[op.Args[0]]
	switch op.code {
	case opIf:
		if math.IsNaN(a) {
			return a
		}
		if a != 0 {
			return slots[op.Args[1]]
		}
		return slots[op.Args[2]]
	case opNz:
		if math.IsNaN(a) {
			return slots[op.Args[1]]
		}
		return a
	case opMin:
		for _, slot := range op.Args[1:] {
			a = extreme(a, slots[slot], false)
		}
		return a
	case opMax:
		for _, slot := range op.Args[1:] {
			a = extreme(a, slots[slot], true)
		}
		return a
	case opSum, opMean:
		for _, slot := range op.Args[1:] {
			a += slots[slot]
		}
		if op.code == opMean {
			a /= float64(len(op.Args))
		}
		return a
	}
	if math.IsNaN(a) {
		return a
	}
	switch op.code {
	case opNeg:
		return -a
	case opNot:
		return truth(a == 0)
	case opAbs:
		return math.Abs(a)
	case opLog:
		return math.Log(a)
	case opExp:
		return math.Exp(a)
	case opSqrt:
		return math.Sqrt(a)
	case opSign:
		return truth(a > 0) - truth(a < 0)
	}
	b := slots[op.Args[1]]
	if math.IsNaN(b) {
		return b
	}
	switch op.code {
	case opAdd:
		return a + b
	case opSub:
		return a - b
	case opMul:
		return a * b
	case opDiv:
		return a / b
	case opPow:
		return math.Pow(a, b)
	case opEq:
		return truth(a == b)
	case opNe:
		return truth(a != b)
	case opGt:
		return truth(a > b)
	case opGe:
		return truth(a >= b)
	case opLt:
		return truth(a < b)
	case opLe:
		return truth(a <= b)
	case opAnd:
		return truth(a != 0 && b != 0)
	case opOr:
		return truth(a != 0 || b != 0)
	case opClip:
		return extreme(extreme(a, b, true), slots[op.Args[2]], false)
	}
	panic("invalid derived instruction: " + op.Op)
}
