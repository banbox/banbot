package fportfolio

import (
	"errors"
	"fmt"
	"math"

	"github.com/banbox/banbot/internal/registry"
	"github.com/banbox/banbot/pkg/stats"
)

// SideRequest is one side's (long or short) allocation problem: the chosen SIDs in
// ascending order and the side's already-reserved notional budget.
type SideRequest struct {
	Chosen []int32
	Sign   float64
	Budget float64
	Config AllocationConfig
	Ctx    PortfolioContext
	Scores map[int32]float64
}

// Allocator turns one side's selection into per-asset NAV-fraction magnitudes (before AssetCap).
// Implementations are registered by AllocationConfig.Method.
type Allocator interface {
	AllocateSide(req SideRequest) ([]float64, error)
}

// allocators maps AllocationConfig.Method to its Allocator.
var allocators = registry.New[string, Allocator]("factor.policy.allocator")

// lookupAllocator resolves a method name; "" is equal and "risk-parity" is the erc alias.
func lookupAllocator(method string) (Allocator, string, error) {
	switch method {
	case "":
		method = "equal"
	case "risk-parity":
		method = "erc"
	}
	a, ok := allocators.Lookup(method)
	if !ok {
		return nil, method, fmt.Errorf("factor: unknown allocation method %q", method)
	}
	return a, method, nil
}

// covarianceAllocator delegates to the solver hook (pkg/stats/risk by default) through allocateSideCovariance.
type covarianceAllocator struct{ method string }

func (a covarianceAllocator) AllocateSide(req SideRequest) ([]float64, error) {
	weights, err := allocateSideCovariance(req.Chosen, req.Sign, a.method, req.Config, req.Ctx, req.Scores)
	if err != nil {
		return nil, err
	}
	values := make([]float64, len(weights))
	for i, w := range weights {
		values[i] = req.Budget * w
	}
	return values, nil
}

// proportionalAllocator splits the budget in proportion to a raw per-asset weight.
// adjust, when set, post-processes each value (fixed-notional/vol-target ceilings).
type proportionalAllocator struct {
	// volatility marks methods that consume visible volatility and may fall back to equal.
	volatility bool
	raw        func(req *SideRequest, sid int32, fallbackEqual bool) (float64, error)
	adjust     func(req *SideRequest, value, raw float64, count int, fallbackEqual bool) float64
}

func (a proportionalAllocator) AllocateSide(req SideRequest) ([]float64, error) {
	vol := req.Ctx.Volatility
	fallbackEqual := false
	if a.volatility && req.Ctx.AutoVolatilityFallback {
		for _, sid := range req.Chosen {
			if sigma := vol[sid]; sigma <= 0 || !stats.IsFinite(sigma) {
				fallbackEqual = true
				break
			}
		}
	}
	raws := make([]float64, len(req.Chosen))
	total := 0.0
	for i, sid := range req.Chosen {
		v := 1.0
		if a.raw != nil {
			var err error
			if v, err = a.raw(&req, sid, fallbackEqual); err != nil {
				return nil, err
			}
		}
		raws[i] = v
		total += v
	}
	values := make([]float64, len(raws))
	for i := range raws {
		value := 0.0
		if total > 0 {
			value = req.Budget * raws[i] / total
		}
		if a.adjust != nil {
			value = a.adjust(&req, value, raws[i], len(raws), fallbackEqual)
		}
		values[i] = value
	}
	return values, nil
}

func inverseVolRaw(req *SideRequest, sid int32, fallbackEqual bool) (float64, error) {
	if fallbackEqual {
		return 1, nil
	}
	sigma := req.Ctx.Volatility[sid]
	if sigma <= 0 || !stats.IsFinite(sigma) {
		return 0, errors.New("factor: allocation requires positive visible volatility")
	}
	return 1 / sigma, nil
}

func init() {
	allocators.MustRegister("equal", proportionalAllocator{})
	allocators.MustRegister("score", proportionalAllocator{raw: func(req *SideRequest, sid int32, _ bool) (float64, error) {
		return math.Abs(req.Scores[sid]), nil
	}})
	allocators.MustRegister("inverse-volatility", proportionalAllocator{volatility: true, raw: inverseVolRaw})
	allocators.MustRegister("vol-target", proportionalAllocator{volatility: true, raw: inverseVolRaw,
		adjust: func(req *SideRequest, value, raw float64, count int, fallbackEqual bool) float64 {
			if fallbackEqual {
				return value
			}
			return math.Min(value, req.Config.VolTarget*raw/float64(count))
		}})
	allocators.MustRegister("fixed-notional", proportionalAllocator{
		raw: func(req *SideRequest, _ int32, _ bool) (float64, error) {
			return req.Config.FixedNotional / req.Ctx.Spec.Budget.NAV, nil
		},
		adjust: func(_ *SideRequest, value, raw float64, _ int, _ bool) float64 { return math.Min(value, raw) }})
	for _, method := range []string{"erc", "hrp", "min-variance", "mean-variance"} {
		allocators.MustRegister(method, covarianceAllocator{method})
	}
}

// AllocateSelectedContext extends AllocateSelected with covariance/return history
// and solver hooks for ERC (risk-parity), HRP, min-variance, and mean-variance.
// The per-side weighting is delegated to the Allocator registered under c.Allocation.Method.
func AllocateSelectedContext(selected map[int32]float64, c PortfolioPolicyConfig, ctx PortfolioContext, scores map[int32]float64) (map[int32]float64, error) {
	allocator, _, err := lookupAllocator(c.Allocation.Method)
	if err != nil {
		return nil, err
	}
	result := map[int32]float64{}
	for _, sign := range []float64{1, -1} {
		budget := c.LongNotional
		hasGate := c.Selection.LongMinScore != nil
		if sign < 0 {
			budget = c.ShortNotional
			hasGate = c.Selection.ShortMaxScore != nil
		}
		if c.Selection.UnfilledSlotPolicy == "cash" || (c.Selection.UnfilledSlotPolicy == "" && hasGate) {
			selectedSum := 0.0
			for _, sid := range mapSIDs(selected) {
				if w := selected[sid]; w*sign > 0 {
					selectedSum += math.Abs(w)
				}
			}
			if selectedSum < budget {
				budget = selectedSum
			}
		}
		budget *= 1 - c.Allocation.ReserveRatio
		var chosen []int32
		for _, sid := range mapSIDs(selected) {
			if selected[sid]*sign > 0 {
				chosen = append(chosen, sid)
			}
		}
		if len(chosen) == 0 {
			continue
		}
		values, err := allocator.AllocateSide(SideRequest{Chosen: chosen, Sign: sign, Budget: budget, Config: c.Allocation, Ctx: ctx, Scores: scores})
		if err != nil {
			return nil, err
		}
		for i, sid := range chosen {
			value := values[i]
			if c.Allocation.AssetCap > 0 {
				value = math.Min(value, c.Allocation.AssetCap)
			}
			result[sid] = sign * value
		}
	}
	return result, nil
}
