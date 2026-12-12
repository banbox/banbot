package factor

import (
	ta "github.com/banbox/banta"
	"github.com/banbox/banta/tav"
)

// Volume and order-flow family: builders and registrations.

// VWMA averages price with volume weights over valid price/volume pairs.
func VWMA(price, volume *Node, period int) *Node {
	return periodIndicator("vwma", period, price, volume)
}

// OBV starts with the first valid volume and adds/subtracts subsequent volumes
// according to the close change. Equal closes leave the value unchanged.
func OBV(close, volume *Node) *Node { return technicalNode("obv", close, volume) }

// CMF computes Chaikin Money Flow over period positive-volume bars.
func CMF(high, low, close, volume *Node, period int) *Node {
	return periodIndicator("cmf", period, high, low, close, volume)
}

// ADL computes the cumulative Accumulation/Distribution Line from the first valid OHLCV tuple.
func ADL(high, low, close, volume *Node) *Node {
	return technicalNode("adl", high, low, close, volume)
}

// ChaikinOsc computes the Chaikin Oscillator EMA(ADL, fast) - EMA(ADL, slow) (requires fast < slow).
func ChaikinOsc(high, low, close, volume *Node, fast, slow int) *Node {
	n := technicalNode("adosc", high, low, close, volume)
	n.Spec.Parameters = map[string]float64{"fast": float64(fast), "slow": float64(slow)}
	return n
}

// ADOSC is an alias for ChaikinOsc.
func ADOSC(high, low, close, volume *Node, fast, slow int) *Node {
	return ChaikinOsc(high, low, close, volume, fast, slow)
}

// VolumeDelta computes single-bar net taker buy volume: 2*buyVolume - volume.
func VolumeDelta(volume, buyVolume *Node) *Node {
	return technicalNode("volume-delta", volume, buyVolume)
}

// CVD computes Cumulative Volume Delta by accumulating 2*buyVolume - volume from the first valid tuple.
func CVD(volume, buyVolume *Node) *Node {
	return technicalNode("cvd", volume, buyVolume)
}

// RollingCVD computes the rolling sum of VolumeDelta (2*buyVolume - volume) over period valid tuples.
func RollingCVD(volume, buyVolume *Node, period int) *Node {
	return periodIndicator("rolling-cvd", period, volume, buyVolume)
}

// TakerBuyRatio computes rolling sum(buyVolume) / sum(volume) in [0, 1] over period valid non-negative tuples.
func TakerBuyRatio(volume, buyVolume *Node, period int) *Node {
	return periodIndicator("taker-buy-ratio", period, volume, buyVolume)
}

func init() {
	RegisterOp(indicator(OpDef{Name: "vwma", Family: "volume", Arity: 2, Params: periodParams, MinPeriod: 1, Doc: "Volume-weighted moving average of price.",
		Step:  stepOf(func(in []*ta.Series, p int) *ta.Series { return ta.VWMA(in[0], in[1], p) }),
		Batch: batchOf(func(in [][]float64, p int) []float64 { return tav.VWMA(in[0], in[1], p) }),
		Expr:  periodExpr([]string{"ts.vwma"}, fieldsCV, func(in []*Node, p int) *Node { return VWMA(in[0], in[1], p) })}))
	RegisterOp(indicator(OpDef{Name: "obv", Family: "volume", Arity: 2, Doc: "On-balance volume.", Lookback: lookbackFixed(0, 2),
		Step:  func(NodeSpec) StepFn { return func(in []*ta.Series) float64 { return ta.OBV(in[0], in[1]).Get(0) } },
		Batch: func(NodeSpec) BatchFn { return func(in [][]float64) []float64 { return tav.OBV(in[0], in[1]) } },
		Expr:  plainExpr([]string{"ts.obv"}, fieldsCV, func(in []*Node) *Node { return OBV(in[0], in[1]) })}))
	RegisterOp(indicator(OpDef{Name: "adl", Family: "volume", Arity: 4, Doc: "Cumulative accumulation/distribution line.", Lookback: lookbackFixed(0, 2),
		Step: func(NodeSpec) StepFn {
			return func(in []*ta.Series) float64 { return ta.ADLHLCV(in[0], in[1], in[2], in[3]).Get(0) }
		},
		Batch: func(NodeSpec) BatchFn {
			return func(in [][]float64) []float64 { return tav.ADL(in[0], in[1], in[2], in[3]) }
		},
		Expr: plainExpr([]string{"ts.adl"}, fieldsHLCV, func(in []*Node) *Node { return ADL(in[0], in[1], in[2], in[3]) })}))
	RegisterOp(indicator(OpDef{Name: "adosc", Family: "volume", Arity: 4, Params: intParams("fast", "slow"), MinPeriod: 1, Doc: "Chaikin oscillator: EMA(ADL, fast) - EMA(ADL, slow) (fast < slow).",
		Lookback: func(spec NodeSpec) (int, int) { return int(spec.Parameters["slow"]) - 1, int(spec.Parameters["slow"]) },
		Step: func(spec NodeSpec) StepFn {
			f, s := int(spec.Parameters["fast"]), int(spec.Parameters["slow"])
			return func(in []*ta.Series) float64 { return technicalADOSC(in[0], in[1], in[2], in[3], f, s).Get(0) }
		},
		Batch: func(spec NodeSpec) BatchFn {
			f, s := int(spec.Parameters["fast"]), int(spec.Parameters["slow"])
			return func(in [][]float64) []float64 { return tav.ADOSC(in[0], in[1], in[2], in[3], f, s) }
		},
		Expr: &ExprDef{Names: []string{"ts.adosc", "ts.chaikin_osc"}, Defaults: fieldsHLCV, Build: func(in []*Node, p []float64) (*Node, error) {
			if p[0] >= p[1] {
				return nil, &ExprError{Arg: -1, Msg: "ADOSC requires fast < slow"}
			}
			return ChaikinOsc(in[0], in[1], in[2], in[3], int(p[0]), int(p[1])), nil
		}}}))
	RegisterOp(indicator(OpDef{Name: "cmf", Family: "volume", Arity: 4, Params: periodParams, MinPeriod: 1, Doc: "Chaikin money flow.",
		Step:  stepOf(func(in []*ta.Series, p int) *ta.Series { return ta.CMFHLCV(in[0], in[1], in[2], in[3], p) }),
		Batch: batchOf(func(in [][]float64, p int) []float64 { return tav.CMF(in[0], in[1], in[2], in[3], p) }),
		Expr:  periodExpr([]string{"ts.cmf"}, fieldsHLCV, func(in []*Node, p int) *Node { return CMF(in[0], in[1], in[2], in[3], p) })}))
	RegisterOp(indicator(OpDef{Name: "volume-delta", Family: "volume", Arity: 2, Doc: "Single-bar net taker buy volume: 2*buy_volume - volume.", Lookback: lookbackFixed(0, 2),
		Step: func(NodeSpec) StepFn {
			return func(in []*ta.Series) float64 { return ta.VolumeDelta(in[0], in[1]).Get(0) }
		},
		Batch: func(NodeSpec) BatchFn { return func(in [][]float64) []float64 { return tav.VolumeDelta(in[0], in[1]) } },
		Expr:  plainExpr([]string{"ts.volume_delta"}, fieldsVolBuy, func(in []*Node) *Node { return VolumeDelta(in[0], in[1]) })}))
	RegisterOp(indicator(OpDef{Name: "cvd", Family: "volume", Arity: 2, Doc: "Cumulative volume delta.", Lookback: lookbackFixed(0, 2),
		Step:  func(NodeSpec) StepFn { return func(in []*ta.Series) float64 { return ta.CVD(in[0], in[1]).Get(0) } },
		Batch: func(NodeSpec) BatchFn { return func(in [][]float64) []float64 { return tav.CVD(in[0], in[1]) } },
		Expr:  plainExpr([]string{"ts.cvd"}, fieldsVolBuy, func(in []*Node) *Node { return CVD(in[0], in[1]) })}))
	RegisterOp(indicator(OpDef{Name: "rolling-cvd", Family: "volume", Arity: 2, Params: periodParams, MinPeriod: 1, Doc: "Rolling sum of volume delta.",
		Step:  stepOf(func(in []*ta.Series, p int) *ta.Series { return ta.RollingCVD(in[0], in[1], p) }),
		Batch: batchOf(func(in [][]float64, p int) []float64 { return tav.RollingCVD(in[0], in[1], p) }),
		Expr:  periodExpr([]string{"ts.rolling_cvd"}, fieldsVolBuy, func(in []*Node, p int) *Node { return RollingCVD(in[0], in[1], p) })}))
	RegisterOp(indicator(OpDef{Name: "taker-buy-ratio", Family: "volume", Arity: 2, Params: periodParams, MinPeriod: 1, Doc: "Rolling taker buy volume over volume, in [0, 1].",
		Step:  stepOf(func(in []*ta.Series, p int) *ta.Series { return ta.TakerBuyRatio(in[0], in[1], p) }),
		Batch: batchOf(func(in [][]float64, p int) []float64 { return tav.TakerBuyRatio(in[0], in[1], p) }),
		Expr:  periodExpr([]string{"ts.taker_buy_ratio"}, fieldsVolBuy, func(in []*Node, p int) *Node { return TakerBuyRatio(in[0], in[1], p) })}))
}
