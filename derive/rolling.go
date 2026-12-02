package derive

import "math"

type sample struct{ x, y float64 }
type extremePoint struct {
	index int64
	value float64
}

type rolling struct {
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

func newRolling(op instruction) rolling {
	r := rolling{size: op.Window}
	if op.Op != "ema" {
		r.ring = make([]sample, op.Window)
	}
	if op.Op == "highest" || op.Op == "lowest" {
		r.deque = make([]extremePoint, op.Window)
	}
	return r
}

func finite(v float64) bool { return !math.IsNaN(v) && !math.IsInf(v, 0) }

func (r *rolling) push(op string, x, y float64) float64 {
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
	if full && finite(old.x) && finite(old.y) {
		r.remove(old, moments)
	}
	if finite(x) && finite(y) {
		r.add(current, moments)
	}
	// Rebuild periodically to bound floating-point drift from subtraction.
	if full && r.pos == 0 {
		r.valid, r.sum, r.meanX, r.meanY, r.m2X, r.m2Y, r.co = 0, 0, 0, 0, 0, 0, 0
		for _, v := range r.ring {
			if finite(v.x) && finite(v.y) {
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

func (r *rolling) add(v sample, moments bool) {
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

func (r *rolling) remove(v sample, moments bool) {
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

func (r *rolling) pushEMA(x float64) float64 {
	if !finite(x) {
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

func (r *rolling) pushExtreme(high bool, x, old float64, full bool) float64 {
	if full && finite(old) {
		r.valid--
	}
	if r.length > 0 && r.deque[r.head].index <= r.count-int64(r.size) {
		r.head = (r.head + 1) % r.size
		r.length--
	}
	if finite(x) {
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
