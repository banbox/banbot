package core

import (
	"bytes"
	"math"
	"strconv"
	"strings"
	"unicode"

	"gopkg.in/yaml.v3"
)

// KeyStratSidTf is the key of one job's performance record: strategy, instrument sid and timeframe. The sid is
// the identity of the instrument, so one symbol traded in two markets keeps two records.
func KeyStratSidTf(stagy string, sid int32, tf string) string {
	var b strings.Builder
	b.Grow(len(tf) + len(stagy) + 14)
	b.WriteString(stagy)
	b.WriteString("_")
	b.WriteString(strconv.FormatInt(int64(sid), 10))
	b.WriteString("_")
	b.WriteString(tf)
	return b.String()
}

func (p *JobPerf) GetAmount(amount float64) float64 {
	return amount * p.Score
}

func (p *PerfSta) FindGID(val float64) int {
	if p.Splits == nil {
		panic("PerfSta.Splits is empty, FindGID fail")
	}
	for i, gp := range p.Splits {
		if val < gp {
			return i
		}
	}
	return len(p.Splits)
}

func (p *PerfSta) Log2(profit float64) float64 {
	logPft := math.Log2(math.Abs(profit)*p.Delta + 1)
	if profit < 0 {
		logPft = -logPft
	}
	return logPft
}

func PNorm(min, max float64) *Param {
	return &Param{
		VType: VTypeNorm,
		Min:   min,
		Max:   max,
	}
}

func PNormF(min, max, mean, rate float64) *Param {
	return &Param{
		VType: VTypeNorm,
		Min:   min,
		Max:   max,
		Mean:  mean,
		Rate:  rate,
	}
}

func PUniform(min, max float64) *Param {
	return &Param{
		VType: VTypeUniform,
		Min:   min,
		Max:   max,
	}
}

/*
OptSpace Returns a uniformly distributed interval for use in hyperparameter searches 返回一个均匀分布的区间，用于超参数搜索
*/
func (p *Param) OptSpace() (float64, float64) {
	if p.VType == VTypeNorm {
		return p.toNormXSpace()
	} else {
		return p.Min, p.Max
	}
}

/*
ToRegular Hyperparameter values that map a uniform distribution to a normal distribution 将均匀分布映射为正态分布的超参数值
*/
func (p *Param) ToRegular(x float64) (float64, bool) {
	if p.VType == VTypeNorm {
		scale := max(p.Mean-p.Min, p.Max-p.Mean)
		normVal := p.norm(x) / p.getEdgeY()
		x = normVal*scale + p.Mean
	}
	if x < p.Min || x > p.Max {
		return min(p.Max, max(x, p.Min)), false
	}
	return x, true
}

func (p *Param) getEdgeY() float64 {
	if p.edgeY == 0 {
		p.edgeY = p.norm(0.5)
	}
	return p.edgeY
}

/*
Given the current y value range, return the x corresponding value range of the inverse normal distribution
已知当前y值域，返回反正态分布的x对应值域
*/
func (p *Param) toNormXSpace() (float64, float64) {
	// 使用pow(x, 3) + x/(20*rate) 来拟合符合正态分布的值域
	// x : [-0.5, 0.5]
	// y : [-0.15, 0.15]当rate=1
	neg, pos := p.Mean-p.Min, p.Max-p.Mean
	xMin, xMax := -0.5, 0.5
	height := p.getEdgeY()
	y := float64(0)
	if neg < pos {
		y = -neg * height / pos
	} else {
		y = pos * height / neg
	}
	x := p.calcNormX(y, 1e-6, 1000)
	if y > 0 {
		xMax = x
	} else {
		xMin = x
	}
	return xMin, xMax
}

func (p *Param) norm(x float64) float64 {
	return math.Pow(x, 3) + x/(p.Rate*20)
}

/*
Derivative of norm
*/
func (p *Param) dNorm(x float64) float64 {
	return 3*math.Pow(x, 2) + 1/(p.Rate*20)
}

/*
Calculate y=pow(x, 3) + x/20 when y is given, the value of x
计算y=pow(x, 3) + x/20当给定y时，x的值
*/
func (p *Param) calcNormX(y, tol float64, maxIter int) float64 {
	x := float64(0)
	for i := 0; i < maxIter; i++ {
		x = x - (p.norm(x)-y)/p.dNorm(x)
		if math.Abs(p.norm(x)-y) < tol {
			return x
		}
	}
	return x
}

func IsLimitOrder(t int) bool {
	return t == OrderTypeLimit || t == OrderTypeLimitMaker
}

func MarshalYaml(v any) ([]byte, error) {
	var buf bytes.Buffer
	enc := yaml.NewEncoder(&buf)
	enc.SetIndent(2)
	err := enc.Encode(v)
	_ = enc.Close()
	return buf.Bytes(), err
}

func CountDigit(text string) int {
	count := 0
	for _, c := range text {
		if unicode.IsDigit(c) {
			count += 1
		}
	}
	return count
}

func SplitDigits(s string) []string {
	var result []string
	var currentDigits strings.Builder

	for _, char := range s {
		if unicode.IsDigit(char) {
			currentDigits.WriteRune(char)
		} else {
			if currentDigits.Len() > 0 {
				result = append(result, currentDigits.String())
				currentDigits.Reset()
			}
		}
	}

	if currentDigits.Len() > 0 {
		result = append(result, currentDigits.String())
	}

	return result
}

func (t *TimeValueRange) SetEnd(timeMS int64, val float64) {
	t.StopMS = timeMS
	t.StopValue = val
	t.ValueChg = val - t.StartValue
}
