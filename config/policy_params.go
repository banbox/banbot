package config

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banexg/errs"
)

// ID return name_index
func (c *RunPolicyConfig) ID() string {
	if c.Index <= 0 {
		return c.Name
	}
	return fmt.Sprintf("%s_%d", c.Name, c.Index+1)
}

func (c *RunPolicyConfig) Key() string {
	name := c.Name
	dirt := c.OdDirt()
	if dirt == core.OdDirtLong {
		name += ":l"
	} else if dirt == core.OdDirtShort {
		name += ":s"
	}
	tfStr := strings.Join(c.RunTimeframes, "|")
	pairStr := strings.Join(c.Pairs, "|")
	return fmt.Sprintf("%s/%s/%s", name, tfStr, pairStr)
}

func (c *RunPolicyConfig) OdDirt() int {
	dirt := core.OdDirtBoth
	text := strings.TrimSpace(c.Dirt)
	c.Dirt = text
	if text == "long" {
		dirt = core.OdDirtLong
	} else if text == "short" {
		dirt = core.OdDirtShort
	} else if text != "" && text != "any" {
		panic(fmt.Sprintf("unknown run_policy dirt: %v", text))
	}
	return dirt
}

func (c *RunPolicyConfig) Param(k string, dv float64) float64 {
	if v, ok := c.Params[k]; ok {
		return v
	}
	return dv
}

func (c *RunPolicyConfig) Def(k string, dv float64, p *core.Param) float64 {
	val := c.Param(k, dv)
	if p == nil {
		return val
	}
	if p.Mean == 0 {
		p.Mean = dv
	}
	if p.VType == core.VTypeNorm && p.Rate == 0 {
		p.Rate = 1
	}
	if p.Name == "" {
		p.Name = k
	}
	if c.defs == nil {
		c.defs = make(map[string]*core.Param)
	}
	c.defs[k] = p
	return val
}

func (c *RunPolicyConfig) DefInt(k string, dv int, p *core.Param) int {
	val := c.Param(k, float64(dv))
	if p == nil {
		return int(math.Round(val))
	}
	if p.Mean == 0 {
		p.Mean = float64(dv)
	}
	// 确保每个整数命中概率基本一致
	p.Min = math.Round(p.Min) - 0.49
	p.Max = math.Round(p.Max) + 0.49
	p.IsInt = true
	if p.VType == core.VTypeNorm && p.Rate == 0 {
		p.Rate = 1
	}
	if p.Name == "" {
		p.Name = k
	}
	if c.defs == nil {
		c.defs = make(map[string]*core.Param)
	}
	c.defs[k] = p
	return int(math.Round(val))
}

func normalizeBadParamMessage(msg string) string {
	msg = strings.TrimSpace(msg)
	for strings.HasPrefix(msg, "[BadConfig]") {
		msg = strings.TrimSpace(strings.TrimPrefix(msg, "[BadConfig]"))
	}
	if msg == "" {
		return "strategy parameter constraint failed"
	}
	return msg
}

// NewBadParamError builds a typed BadConfig error for a strategy parameter constraint failure.
func NewBadParamError(policy, msg string) *BadParamError {
	clean := normalizeBadParamMessage(msg)
	return &BadParamError{
		Policy:  policy,
		Message: clean,
		Err:     errs.NewMsg(core.ErrBadConfig, "%s", clean),
	}
}

func (e *BadParamError) Error() string {
	if e == nil {
		return ""
	}
	if e.Err != nil {
		return e.Err.Short()
	}
	return "[BadConfig] " + normalizeBadParamMessage(e.Message)
}

func (e *BadParamError) Unwrap() error {
	if e == nil || e.Err == nil {
		return nil
	}
	return e.Err
}

// BanError returns the underlying *errs.Error with code core.ErrBadConfig.
func (e *BadParamError) BanError() *errs.Error {
	if e == nil {
		return nil
	}
	if e.Err != nil && e.Err.Code == core.ErrBadConfig {
		return e.Err
	}
	return errs.NewMsg(core.ErrBadConfig, "%s", normalizeBadParamMessage(e.Message))
}

// AsBadParamError extracts a *BadParamError from a recovered value or wrapped error.
func AsBadParamError(value any) (*BadParamError, bool) {
	if value == nil {
		return nil, false
	}
	if bpe, ok := value.(*BadParamError); ok && bpe != nil {
		return bpe, true
	}
	if err, ok := value.(error); ok {
		var bpe *BadParamError
		if errors.As(err, &bpe) && bpe != nil {
			return bpe, true
		}
	}
	return nil, false
}

// CoerceBadParamError converts a non-runtime strategy constructor panic into a *BadParamError.
func CoerceBadParamError(pol *RunPolicyConfig, recovered any) *BadParamError {
	var polID string
	if pol != nil {
		polID = pol.ID()
	}
	if bpe, ok := AsBadParamError(recovered); ok {
		if bpe.Policy == "" && polID != "" {
			copied := *bpe
			copied.Policy = polID
			return &copied
		}
		return bpe
	}
	if banErr, ok := recovered.(*errs.Error); ok && banErr != nil {
		if banErr.Code == core.ErrBadConfig {
			return &BadParamError{
				Policy:  polID,
				Message: normalizeBadParamMessage(banErr.Message()),
				Err:     banErr,
			}
		}
		return NewBadParamError(polID, banErr.Message())
	}
	if err, ok := recovered.(error); ok {
		var banErr *errs.Error
		if errors.As(err, &banErr) && banErr != nil {
			if banErr.Code == core.ErrBadConfig {
				return &BadParamError{
					Policy:  polID,
					Message: normalizeBadParamMessage(banErr.Message()),
					Err:     banErr,
				}
			}
			return NewBadParamError(polID, banErr.Message())
		}
		return NewBadParamError(polID, err.Error())
	}
	return NewBadParamError(polID, fmt.Sprint(recovered))
}

// Require asserts a parameter constraint inside a strategy constructor.
// When cond is false, it panics with *BadParamError (core.ErrBadConfig).
func (c *RunPolicyConfig) Require(cond bool, msg string) {
	if cond {
		return
	}
	var policy string
	if c != nil {
		policy = c.ID()
	}
	panic(NewBadParamError(policy, msg))
}

// Requiref asserts a parameter constraint with printf-style formatting.
func (c *RunPolicyConfig) Requiref(cond bool, format string, args ...any) {
	if cond {
		return
	}
	c.Require(false, fmt.Sprintf(format, args...))
}

func (c *RunPolicyConfig) IsInt(k string) bool {
	if p, ok := c.defs[k]; ok {
		return p.IsInt
	}
	return false
}

func (c *RunPolicyConfig) HyperParams() []*core.Param {
	res := make([]*core.Param, 0, len(c.defs))
	for _, p := range c.defs {
		res = append(res, p)
	}
	// map order is random: a seeded sampler must see the parameters in a fixed order
	slices.SortFunc(res, func(a, b *core.Param) int { return strings.Compare(a.Name, b.Name) })
	return res
}

// MergeDefsFrom copies hyper-param definitions from o that c does not define yet (existing defs win).
func (c *RunPolicyConfig) MergeDefsFrom(o *RunPolicyConfig) {
	if o == nil || len(o.defs) == 0 {
		return
	}
	if c.defs == nil {
		c.defs = make(map[string]*core.Param, len(o.defs))
	}
	for k, v := range o.defs {
		if _, ok := c.defs[k]; !ok {
			item := *v
			c.defs[k] = &item
		}
	}
}

/*
KeepHyperOnly Only keep the given hyperparameters for optimization and remove other hyperparameters
*/
func (c *RunPolicyConfig) KeepHyperOnly(keys ...string) {
	var res = make(map[string]*core.Param)
	for _, k := range keys {
		if v, ok := c.defs[k]; ok {
			res[k] = v
		}
	}
	c.defs = res
}

func (c *RunPolicyConfig) ToYaml() string {
	data, err := core.MarshalYaml([]*RunPolicyConfig{c})
	if err != nil {
		panic(fmt.Sprintf("marshal run policy fail: %v", err))
	}
	text := strings.TrimSuffix(string(data), "\n")
	return "  " + strings.ReplaceAll(text, "\n", "\n  ") + "\n"
}

// PairDup returns the policy with the parameters of one instrument: `pair_params` keyed `market@symbol`, else
// keyed by the plain symbol. market is the label of the instrument's market ("" = none). The boolean reports
// whether the instrument has its own parameters.
func (c *RunPolicyConfig) PairDup(market, symbol string) (*RunPolicyConfig, bool) {
	params := c.PairParams[market+"@"+symbol]
	if len(params) == 0 {
		params = c.PairParams[symbol]
	}
	isDiff := true
	if len(params) == 0 {
		params = c.Params
		isDiff = false
	}
	res := c.Clone()
	res.Params = params
	return res, isDiff
}
