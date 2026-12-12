package factor

import (
	"math"

	ta "github.com/banbox/banta"
)

// Stateful indicator kernels shared by the incremental Step and the Batch replay.

type technicalRSIState struct {
	previous, gain, loss float64
	count                int
}

// Native v0.4.1 RSI divides every seed delta by period before adding, while
// tav adds the deltas then divides the seed. They differ for overflowing sums
// and for flat seeds. Keep tav's exact arithmetic order and zero-loss behavior
// in a constant-size, forkable Wilder state.
func technicalRSI(input *ta.Series, period int) *ta.Series {
	result := input.To("_factor_rsi", period)
	if result.Cached() {
		return result
	}
	state, _ := result.More.(*technicalRSIState)
	if state == nil {
		state = &technicalRSIState{previous: math.NaN()}
		result.More = state
		result.DupMore = func(value any) any {
			cloned := *value.(*technicalRSIState)
			return &cloned
		}
	}
	current := input.Get(0)
	if math.IsNaN(state.previous) {
		state.previous = current
		return result.Append(math.NaN())
	}
	state.count++
	delta := current - state.previous
	state.previous = current
	gain, loss := 0.0, 0.0
	if delta >= 0 {
		gain = delta
	} else {
		loss = -delta
	}
	if state.count > period {
		state.gain = (state.gain*float64(period-1) + gain) / float64(period)
		state.loss = (state.loss*float64(period-1) + loss) / float64(period)
	} else {
		state.gain += gain
		state.loss += loss
		if state.count == period {
			state.gain /= float64(period)
			state.loss /= float64(period)
		}
	}
	value := math.NaN()
	if state.count >= period {
		value = 100.0
		if state.gain+state.loss != 0 {
			value = 100 * state.gain / (state.gain + state.loss)
		}
	}
	return result.Append(value)
}

type technicalDMIState struct {
	prevH, prevL, prevC    float64
	dmPosMA, dmNegMA, trMA float64
	adx, dxSum             float64
	num, dxCount           int
	hasPrev, adxReady      bool
}

func (s *technicalDMIState) step(h, l, c float64, period int) (plusDI, minusDI, adx float64) {
	if !s.hasPrev {
		s.prevH, s.prevL, s.prevC = h, l, c
		s.hasPrev = true
		return math.NaN(), math.NaN(), math.NaN()
	}
	dmh := h - s.prevH
	dml := s.prevL - l
	tr := max(h-l, math.Abs(h-s.prevC), math.Abs(l-s.prevC))
	s.prevH, s.prevL, s.prevC = h, l, c
	s.num++
	plusDM, minusDM := 0.0, 0.0
	if dmh > max(dml, 0) {
		plusDM = dmh
	} else if dml > max(dmh, 0) {
		minusDM = dml
	}
	if s.num <= period-1 {
		s.dmPosMA += plusDM
		s.dmNegMA += minusDM
		s.trMA += tr
		return math.NaN(), math.NaN(), math.NaN()
	}
	alpha := 1.0 / float64(period)
	s.dmPosMA = s.dmPosMA*(1-alpha) + plusDM
	s.dmNegMA = s.dmNegMA*(1-alpha) + minusDM
	s.trMA = s.trMA*(1-alpha) + tr
	if math.IsNaN(s.trMA) || s.trMA <= 0 {
		return math.NaN(), math.NaN(), math.NaN()
	}
	plusDI = 100 * s.dmPosMA / s.trMA
	minusDI = 100 * s.dmNegMA / s.trMA
	sumDI := plusDI + minusDI
	if math.IsNaN(sumDI) || sumDI <= 0 {
		return plusDI, minusDI, math.NaN()
	}
	dx := math.Abs(plusDI-minusDI) / sumDI * 100
	if !s.adxReady {
		s.dxSum += dx
		s.dxCount++
		if s.dxCount < period {
			return plusDI, minusDI, math.NaN()
		}
		s.adx = s.dxSum / float64(period)
		s.adxReady = true
		return plusDI, minusDI, s.adx
	}
	s.adx = alpha*dx + (1-alpha)*s.adx
	return plusDI, minusDI, s.adx
}

func technicalDMI(operator string, high, low, close *ta.Series, period int) *ta.Series {
	result := close.To("_factor_"+operator, period)
	if result.Cached() {
		return result
	}
	state, _ := result.More.(*technicalDMIState)
	if state == nil {
		state = &technicalDMIState{}
		result.More = state
		result.DupMore = func(value any) any {
			cloned := *value.(*technicalDMIState)
			return &cloned
		}
	}
	plusDI, minusDI, adx := state.step(high.Get(0), low.Get(0), close.Get(0), period)
	switch operator {
	case "dmi-plus":
		return result.Append(plusDI)
	case "dmi-minus":
		return result.Append(minusDI)
	default:
		return result.Append(adx)
	}
}

func technicalDMIBatch(operator string, high, low, close []float64, period int) []float64 {
	n := len(close)
	out := make([]float64, n)
	var state technicalDMIState
	for i := 0; i < n; i++ {
		plusDI, minusDI, adx := state.step(high[i], low[i], close[i], period)
		switch operator {
		case "dmi-plus":
			out[i] = plusDI
		case "dmi-minus":
			out[i] = minusDI
		default:
			out[i] = adx
		}
	}
	return out
}

type technicalSARState struct {
	sar, ep, af float64
	prevH1      float64
	prevH2      float64
	prevL1      float64
	prevL2      float64
	bars        int
	up          bool
}

func (s *technicalSARState) step(h, l, start, inc, maxAF float64) float64 {
	if s.bars == 0 {
		s.up = true
		s.sar = l
		s.ep = h
		s.af = start
		s.prevH1, s.prevL1 = h, l
		s.bars = 1
		return math.NaN()
	}
	if s.bars == 1 {
		s.sar = l
		s.ep = h
		s.af = start
		s.prevH2, s.prevL2 = s.prevH1, s.prevL1
		s.prevH1, s.prevL1 = h, l
		s.bars = 2
		return s.sar
	}
	s.sar = s.sar + s.af*(s.ep-s.sar)
	if s.up {
		s.sar = math.Min(s.sar, s.prevL1)
		if s.bars > 2 {
			s.sar = math.Min(s.sar, s.prevL2)
		}
		if h > s.ep {
			s.ep = h
			s.af = math.Min(maxAF, s.af+inc)
		}
		if l < s.sar {
			s.up = false
			s.sar = s.ep
			s.ep = l
			s.af = start
		}
	} else {
		s.sar = math.Max(s.sar, s.prevH1)
		if s.bars > 2 {
			s.sar = math.Max(s.sar, s.prevH2)
		}
		if l < s.ep {
			s.ep = l
			s.af = math.Min(maxAF, s.af+inc)
		}
		if h > s.sar {
			s.up = true
			s.sar = s.ep
			s.ep = h
			s.af = start
		}
	}
	s.prevH2, s.prevL2 = s.prevH1, s.prevL1
	s.prevH1, s.prevL1 = h, l
	s.bars++
	return s.sar
}

func technicalSAR(high, low *ta.Series, start, inc, maxAF float64) *ta.Series {
	result := high.To("_factor_sar", 0)
	if result.Cached() {
		return result
	}
	state, _ := result.More.(*technicalSARState)
	if state == nil {
		state = &technicalSARState{}
		result.More = state
		result.DupMore = func(value any) any {
			cloned := *value.(*technicalSARState)
			return &cloned
		}
	}
	return result.Append(state.step(high.Get(0), low.Get(0), start, inc, maxAF))
}

func technicalSARBatch(high, low []float64, start, inc, maxAF float64) []float64 {
	out := make([]float64, len(high))
	var state technicalSARState
	for i := range high {
		out[i] = state.step(high[i], low[i], start, inc, maxAF)
	}
	return out
}

type technicalADOSCState struct {
	cum, fast, slow float64
	count           int
}

func technicalADOSC(high, low, close, volume *ta.Series, fast, slow int) *ta.Series {
	result := close.To("_factor_adosc", fast*100000+slow)
	if result.Cached() {
		return result
	}
	state, _ := result.More.(*technicalADOSCState)
	if state == nil {
		state = &technicalADOSCState{}
		result.More = state
		result.DupMore = func(value any) any {
			cloned := *value.(*technicalADOSCState)
			return &cloned
		}
	}
	h, l, c, v := high.Get(0), low.Get(0), close.Get(0), volume.Get(0)
	mf := 0.0
	if h > l {
		mf = ((c - l) - (h - c)) / (h - l)
	}
	state.cum += mf * v
	state.count++
	if state.count == 1 {
		state.fast = state.cum
		state.slow = state.cum
	} else {
		af := 2.0 / float64(fast+1)
		as := 2.0 / float64(slow+1)
		state.fast = af*state.cum + (1-af)*state.fast
		state.slow = as*state.cum + (1-as)*state.slow
	}
	if state.count < slow || math.IsNaN(state.fast) || math.IsNaN(state.slow) {
		return result.Append(math.NaN())
	}
	return result.Append(state.fast - state.slow)
}

func (asset *assetState) evaluateTechnical(index int, node compiledNode, inputs []Numeric) Numeric {
	for _, input := range inputs {
		if input.Validity != Valid {
			return Numeric{math.NaN(), input.Validity}
		}
	}
	if asset.technical == nil {
		asset.technical = make([][]*ta.Series, len(asset.nodes))
	}
	series := asset.technical[index]
	if series == nil {
		series = make([]*ta.Series, len(inputs))
		for i := range series {
			series[i] = asset.env.NewSeries(nil)
		}
		asset.technical[index] = series
	}
	for i, input := range inputs {
		series[i].Append(input.Value)
	}
	value := node.step(series)
	result := numeric(value)
	if math.IsNaN(value) {
		result.Validity = Warmup
	}
	return result
}
