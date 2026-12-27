package entry

import (
	"fmt"
	"math"
	"math/big"
	"strconv"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
)

// timeSeriesCapital is the capital each time-series strategy of an account is declared with out of total, the
// account's capital. A strategy alone has its capital_weight share (all of it without one). Several strategies split
// the capital: a configured capital_weight is that strategy's share, and the strategies without one share what the
// weights leave equally (all of them equally when none has one). defaulted reports that no weight was configured for
// several strategies.
//
// capital_weight written on a policy without `engine` is read here too, for several strategies only: a single one
// keeps the capital it has always been registered with.
func timeSeriesCapital(u *config.Config, account string, total float64) (capital map[ledger.StrategyID]dnum.Dec, defaulted bool, err error) {
	var ids []ledger.StrategyID
	policies := map[ledger.StrategyID]*config.RunPolicyConfig{}
	for _, p := range u.Policies {
		if p.Engine != config.EngineTimeSeries || !mixedLivePolicyAccount(u, p, account) {
			continue
		}
		id := ledger.StrategyID(p.StrategyID)
		if id == "" {
			id = ledger.StrategyID(p.ID())
		}
		if _, seen := policies[id]; !seen {
			ids = append(ids, id)
		}
		policies[id] = p
	}
	capital = make(map[ledger.StrategyID]dnum.Dec, len(ids))
	if len(ids) == 1 {
		capital[ids[0]] = dnum.NewFromFloat(total * policyCapitalWeight(u, policies[ids[0]], account))
		return capital, false, nil
	}
	left := big.NewRat(1, 1)
	var rest []ledger.StrategyID
	for _, id := range ids {
		weight, ok, err := configuredCapitalWeight(policies[id])
		if err != nil {
			return nil, false, err
		}
		if !ok {
			rest = append(rest, id)
			continue
		}
		exact, _ := new(big.Rat).SetString(strconv.FormatFloat(weight, 'f', -1, 64))
		left.Sub(left, exact)
		capital[id] = dnum.NewFromFloat(total * weight)
	}
	if left.Sign() < 0 || left.Sign() == 0 && len(rest) > 0 {
		return nil, false, config.NewIssue(config.CodeCapitalWeightSum, "run_policy.capital_weight",
			"account %q: capital_weight leaves no capital for every strategy (the sum may not exceed 1)", account)
	}
	if len(rest) > 0 {
		share, _ := left.Float64()
		// rounded down to the ledger's finest money scale, so that the parts never add up to more than the total
		each := math.Floor(total*share/float64(len(rest))*1e8) / 1e8
		for _, id := range rest {
			capital[id] = dnum.NewFromFloat(each)
		}
	}
	return capital, len(ids) > 1 && len(rest) == len(ids), nil
}

// configuredCapitalWeight is the capital_weight the policy writes, with or without `engine`.
func configuredCapitalWeight(p *config.RunPolicyConfig) (float64, bool, error) {
	if p.CapitalWeight != nil {
		return *p.CapitalWeight, true, nil
	}
	value, ok := p.More["capital_weight"]
	if !ok {
		return 0, false, nil
	}
	weight, err := strconv.ParseFloat(fmt.Sprint(value), 64)
	if err != nil || !(weight >= 0 && weight <= 1) {
		return 0, false, config.NewIssue(config.CodeCapitalWeightInvalid, "run_policy.capital_weight",
			"run_policy %q: capital_weight must be a number between 0 and 1", p.Name)
	}
	return weight, true, nil
}
