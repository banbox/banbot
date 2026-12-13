package catalog

import (
	"sort"

	"github.com/banbox/banbot/orm"
)

// SetRollRules installs the function that tells the roll rule of a continuous instrument (the hook after a
// download reads it). nil removes it; without it every instrument uses RollRule{}.
func (c *Catalog) SetRollRules(fn func(ins *orm.Instrument) orm.RollRule) {
	if c == nil {
		return
	}
	if fn == nil {
		c.rollRules.Store(nil)
		return
	}
	c.rollRules.Store(&fn)
}

// RollRuleOf returns the roll rule of a continuous instrument: the installed function's answer, else the default.
func (c *Catalog) RollRuleOf(ins *orm.Instrument) orm.RollRule {
	if c == nil {
		return orm.RollRule{}
	}
	if fn := c.rollRules.Load(); fn != nil && *fn != nil {
		return (*fn)(ins)
	}
	return orm.RollRule{}
}

// ContractsOf returns the dated contracts of a continuous instrument: same Scope, Kind future, not combined, the
// same Product, ascending by Expiry (unknown expiry last) then Symbol. Contracts the catalog does not hold (deleted)
// are not listed.
func (c *Catalog) ContractsOf(cont *orm.Instrument) []*orm.Instrument {
	if c == nil || cont == nil || cont.Product == "" {
		return nil
	}
	var out []*orm.Instrument
	c.mu.RLock()
	for _, ins := range c.idSymbols {
		if ins != nil && ins.Scope == cont.Scope && ins.Kind == orm.KindFuture && !ins.Combined && ins.Product == cont.Product {
			out = append(out, ins)
		}
	}
	c.mu.RUnlock()
	sort.Slice(out, func(i, j int) bool { return orm.RollInsLess(out[i], out[j]) })
	return out
}

// continuousOf returns the continuous futures instruments a contract belongs to.
func (c *Catalog) ContinuousOf(contract *orm.Instrument) []*orm.Instrument {
	if c == nil || contract == nil || contract.Combined || contract.Kind != orm.KindFuture || contract.Product == "" {
		return nil
	}
	var out []*orm.Instrument
	c.mu.RLock()
	for _, ins := range c.idSymbols {
		if ins != nil && ins.Scope == contract.Scope && ins.Kind == orm.KindFuture && ins.Combined && ins.Product == contract.Product {
			out = append(out, ins)
		}
	}
	c.mu.RUnlock()
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}
