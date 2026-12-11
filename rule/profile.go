package rule

import (
	"bytes"
	"embed"
	"fmt"
	"sort"
	"strings"
	"time"
	_ "time/tzdata" // fee schedules are dated in the profile's time zone

	"gopkg.in/yaml.v3"
)

//go:embed profiles/*.yml
var profileFS embed.FS

// ruleDef is the body of a rule layer and, fully merged, the declaration of a RuleSet.
type ruleDef struct {
	Multiplier  float64      `yaml:"multiplier"`
	Tradability Tradability  `yaml:"tradability"`
	Sizing      Sizing       `yaml:"sizing"`
	Fees        []FeeDef     `yaml:"fees"`
	Margin      Margin       `yaml:"margin"`
	Settlement  Settlement   `yaml:"settlement"`
	Position    PositionMode `yaml:"position"`
}

// profileFile is the YAML schema of a profile.
type profileFile struct {
	Name     string     `yaml:"name"`
	Extends  string     `yaml:"extends"`
	Desc     string     `yaml:"desc"`
	Timezone string     `yaml:"timezone"`
	Default  yaml.Node  `yaml:"default"`
	Rules    []ruleFile `yaml:"rules"`
}

type ruleFile struct {
	Match matchDef  `yaml:"match"`
	Set   yaml.Node `yaml:"set"`
}

// matchDef selects instruments. Every field that is set must match; a list matches any of
// its values.
type matchDef struct {
	Symbol  strList `yaml:"symbol"`
	Product strList `yaml:"product"`
	Asset   strList `yaml:"asset"`
	Scope   strList `yaml:"scope"`
	Kind    strList `yaml:"kind"`
	Inverse *bool   `yaml:"inverse"`
}

// strList decodes a scalar or a sequence of scalars.
type strList []string

func (s *strList) UnmarshalYAML(n *yaml.Node) error {
	if n.Kind == yaml.ScalarNode {
		*s = strList{n.Value}
		return nil
	}
	var v []string
	if err := n.Decode(&v); err != nil {
		return err
	}
	*s = v
	return nil
}

func (s strList) has(v string) bool {
	for _, x := range s {
		if x == v {
			return true
		}
	}
	return false
}

func (m *matchDef) matches(s *Spec) bool {
	return (len(m.Symbol) == 0 || m.Symbol.has(s.Symbol)) &&
		(len(m.Product) == 0 || m.Product.has(s.Product)) &&
		(len(m.Asset) == 0 || m.Asset.has(s.Asset)) &&
		(len(m.Scope) == 0 || m.Scope.has(s.Scope)) &&
		(len(m.Kind) == 0 || m.Kind.has(s.Kind)) &&
		(m.Inverse == nil || *m.Inverse == s.Inverse)
}

// Layer tiers, least specific first. Spec facts sit between tierProduct and tierSymbol.
const (
	tierClass = iota
	tierProduct
	tierSymbol
)

// rank orders the layers a spec matches: tier, then the number of class fields matched.
func (m *matchDef) rank() (tier, fields int) {
	for _, n := range []int{len(m.Asset), len(m.Scope), len(m.Kind)} {
		if n > 0 {
			fields++
		}
	}
	if m.Inverse != nil {
		fields++
	}
	switch {
	case len(m.Symbol) > 0:
		tier = tierSymbol
	case len(m.Product) > 0:
		tier = tierProduct
	}
	return
}

type layer struct {
	match        matchDef
	set          *yaml.Node
	tier, fields int
}

// profile is an immutable, parsed profile. Load replaces it rather than changing it.
type profile struct {
	name   string
	loc    *time.Location
	def    *yaml.Node
	layers []layer // in declaration order
}

// Patch is a parsed partial rule body (the content of a rule's "set"), used as the
// instrument-level override in Spec.Override.
type Patch struct{ node *yaml.Node }

// ParsePatch parses a YAML or JSON rule body such as `{sizing: {lot: 200}}`. Unknown keys
// are an error.
func ParsePatch(data []byte) (*Patch, error) {
	var n yaml.Node
	if err := yaml.Unmarshal(data, &n); err != nil {
		return nil, fmt.Errorf("rule: parse patch: %w", err)
	}
	body := unwrap(&n)
	if _, err := decodeDef(body); err != nil {
		return nil, fmt.Errorf("rule: parse patch: %w", err)
	}
	return &Patch{node: body}, nil
}

// MergePatches layers patches: a later one overrides an earlier one key by key (the merge the profile layers use).
// nil patches are skipped; the result is nil when none is left.
func MergePatches(patches ...*Patch) *Patch {
	var node *yaml.Node
	for _, p := range patches {
		if p == nil || p.node == nil {
			continue
		}
		node = mergeNode(node, p.node)
	}
	if node == nil {
		return nil
	}
	return &Patch{node: node}
}

// String is the patch as a single-line YAML (flow) document, the form ParsePatch reads back; "" for nil.
func (p *Patch) String() string {
	if p == nil || p.node == nil {
		return ""
	}
	n := cloneNode(p.node)
	var setFlow func(*yaml.Node)
	setFlow = func(x *yaml.Node) {
		if x.Kind == yaml.MappingNode || x.Kind == yaml.SequenceNode {
			x.Style |= yaml.FlowStyle
		}
		for _, c := range x.Content {
			setFlow(c)
		}
	}
	setFlow(n)
	out, err := yaml.Marshal(n)
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(out))
}

// parseProfile decodes one profile document and validates every rule body on its own.
func parseProfile(data []byte) (*profileFile, error) {
	var f profileFile
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	if err := dec.Decode(&f); err != nil {
		return nil, fmt.Errorf("rule: parse profile: %w", err)
	}
	if f.Name == "" {
		return nil, fmt.Errorf("rule: profile without name")
	}
	if _, err := decodeDef(&f.Default); err != nil {
		return nil, fmt.Errorf("rule: profile %q default: %w", f.Name, err)
	}
	for i := range f.Rules {
		if _, err := decodeDef(&f.Rules[i].Set); err != nil {
			return nil, fmt.Errorf("rule: profile %q rule %d: %w", f.Name, i+1, err)
		}
	}
	return &f, nil
}

// build turns a parsed file into a profile, on top of base (nil for a new profile).
func (f *profileFile) build(base *profile) (*profile, error) {
	p := &profile{name: f.Name, loc: time.UTC}
	if base != nil {
		p.loc, p.def = base.loc, base.def
		p.layers = append(p.layers, base.layers...)
	}
	if f.Timezone != "" {
		loc, err := time.LoadLocation(f.Timezone)
		if err != nil {
			return nil, fmt.Errorf("rule: profile %q: %w", f.Name, err)
		}
		p.loc = loc
	}
	p.def = mergeNode(p.def, &f.Default)
	for i := range f.Rules {
		r := &f.Rules[i]
		l := layer{match: r.Match, set: cloneNode(unwrap(&r.Set))}
		l.tier, l.fields = r.Match.rank()
		if l.tier == tierClass && l.fields == 0 {
			return nil, fmt.Errorf("rule: profile %q rule %d: empty match", f.Name, i+1)
		}
		p.layers = append(p.layers, l)
	}
	return p, nil
}

// resolveDef merges every layer that applies to spec and decodes the result.
func (p *profile) resolveDef(spec *Spec) (*ruleDef, error) {
	var hit []*layer
	for i := range p.layers {
		if p.layers[i].match.matches(spec) {
			hit = append(hit, &p.layers[i])
		}
	}
	sort.SliceStable(hit, func(i, j int) bool {
		if hit[i].tier != hit[j].tier {
			return hit[i].tier < hit[j].tier
		}
		return hit[i].fields < hit[j].fields
	})
	node := p.def
	i := 0
	for ; i < len(hit) && hit[i].tier < tierSymbol; i++ {
		node = mergeNode(node, hit[i].set)
	}
	facts, err := specFacts(spec, node)
	if err != nil {
		return nil, err
	}
	node = mergeNode(node, facts)
	for ; i < len(hit); i++ {
		node = mergeNode(node, hit[i].set)
	}
	if spec.Override != nil {
		node = mergeNode(node, spec.Override.node)
	}
	return decodeDef(node)
}

// specFacts is the rule layer made of the known facts of a Spec. lower is the merge of the layers below it
// (default, class and product rules): the fee facts are written against its fee components.
func specFacts(s *Spec, lower *yaml.Node) (*yaml.Node, error) {
	type tradability struct {
		SellLockDays *int    `yaml:"sell_lock_days,omitempty"`
		ShortAllowed *bool   `yaml:"short_allowed,omitempty"`
		PriceLimit   string  `yaml:"price_limit,omitempty"`
		LimitUpPct   float64 `yaml:"limit_up_pct,omitempty"`
		LimitDownPct float64 `yaml:"limit_down_pct,omitempty"`
	}
	type sizing struct {
		Lot         float64    `yaml:"lot,omitempty"`
		QtyStep     float64    `yaml:"qty_step,omitempty"`
		Fractional  bool       `yaml:"fractional,omitempty"`
		OddLot      string     `yaml:"odd_lot,omitempty"`
		MinBuyQty   float64    `yaml:"min_buy_qty,omitempty"`
		BuyQtyStep  float64    `yaml:"buy_qty_step,omitempty"`
		MinQty      float64    `yaml:"min_qty,omitempty"`
		MaxQty      float64    `yaml:"max_qty,omitempty"`
		MinNotional float64    `yaml:"min_notional,omitempty"`
		Tick        float64    `yaml:"tick,omitempty"`
		Ticks       []TickBand `yaml:"ticks,omitempty"`
	}
	type margin struct {
		Rate             float64 `yaml:"rate,omitempty"`
		RateShort        float64 `yaml:"rate_short,omitempty"`
		Maint            float64 `yaml:"maint,omitempty"`
		MaintShort       float64 `yaml:"maint_short,omitempty"`
		Amount           float64 `yaml:"amount,omitempty"`
		AmountShort      float64 `yaml:"amount_short,omitempty"`
		MaintAmount      float64 `yaml:"maint_amount,omitempty"`
		MaintAmountShort float64 `yaml:"maint_amount_short,omitempty"`
		MaxLeverage      float64 `yaml:"max_leverage,omitempty"`
	}
	type settlement struct {
		CashDays *int   `yaml:"cash_days,omitempty"`
		Delivery string `yaml:"delivery,omitempty"`
		Accrued  *bool  `yaml:"accrued,omitempty"`
	}
	type position struct {
		Cover string `yaml:"cover,omitempty"`
	}
	facts := struct {
		Multiplier  float64     `yaml:"multiplier,omitempty"`
		Tradability tradability `yaml:"tradability"`
		Sizing      sizing      `yaml:"sizing"`
		Fees        []any       `yaml:"fees,omitempty"`
		Margin      margin      `yaml:"margin"`
		Settlement  settlement  `yaml:"settlement"`
		Position    position    `yaml:"position"`
	}{Multiplier: s.Multiplier,
		Sizing: sizing{s.Lot, s.QtyStep, s.Fractional, s.OddLot, s.MinBuyQty, s.BuyQtyStep, s.MinQty, s.MaxQty,
			s.MinNotional, s.Tick, s.Ticks},
		Settlement: settlement{Delivery: s.Delivery}, Position: position{s.Cover}}

	tr := &facts.Tradability
	if s.SellLock.Known {
		tr.SellLockDays = &s.SellLock.N
	}
	if s.ShortSell != Unknown {
		short := s.ShortSell == Yes
		tr.ShortAllowed = &short
	}
	switch s.PriceLimit {
	case Yes: // the limit prices of a day are data; the rule is that a locked limit blocks fills
		tr.PriceLimit = "lock"
	case No:
		tr.PriceLimit = "none"
	}
	tr.LimitUpPct, tr.LimitDownPct = s.LimitUpPct, s.LimitDownPct
	if s.CashDays.Known {
		facts.Settlement.CashDays = &s.CashDays.N
	}
	if s.Accrued != Unknown {
		accrued := s.Accrued == Yes
		facts.Settlement.Accrued = &accrued
	}

	// The detailed long rate wins over the single rate; a short figure is passed only when it differs.
	m, mg := &s.Margin, &facts.Margin
	mg.Rate, mg.MaxLeverage = s.MarginRate, s.MaxLeverage
	if m.InitLong > 0 {
		mg.Rate = m.InitLong
	}
	mg.RateShort, mg.Maint, mg.MaintShort = m.InitShort, m.MaintLong, m.MaintShort
	mg.Amount, mg.AmountShort, mg.MaintAmount, mg.MaintAmountShort = m.InitLongAmt, m.InitShortAmt, m.MaintLongAmt, m.MaintShortAmt

	if len(s.Fees) > 0 || s.StampDuty != Unknown || s.TransferFee != Unknown {
		def, err := decodeDef(lower)
		if err != nil {
			return nil, err
		}
		facts.Fees = feeFacts(s, def.Fees)
	}
	var n yaml.Node
	if err := n.Encode(facts); err != nil {
		return nil, fmt.Errorf("rule: encode spec of %q: %w", s.Symbol, err)
	}
	return &n, nil
}

// feeFacts turns the fee facts of a Spec into fee entries of the Spec layer, written against lower, the fee
// components of the layers below it:
//
//   - A venue item takes the place of the lower component of its type: it keeps that component's name (so an
//     instrument rule or override written against the profile still patches it) and its rounding, and replaces
//     everything else, dated schedule included. The n-th item of a type takes the n-th component of that type;
//     further components of the type are disabled, further items are added under a new name (the type, or
//     "venue_<type>[_n]" when that name is taken).
//   - Components of types the venue does not report stay, because the items are a part of the charges: an
//     exchange's fees with the broker's commission on top, or a venue's schedule without taxes. Only
//     SourceAccount says the items are everything the account pays, so there every other component is disabled.
//   - Without a tax (transfer) item, Spec.StampDuty (TransferFee) disables or enables the components of that type.
func feeFacts(s *Spec, lower []FeeDef) []any {
	type toggle struct {
		Name     string `yaml:"name"`
		Disabled bool   `yaml:"disabled"`
	}
	var res []any
	taken := make(map[string]bool, len(lower))
	for i := range lower {
		taken[lower[i].Name] = true
	}
	used := make([]bool, len(lower))
	reported := map[string]bool{}
	for _, f := range s.Fees {
		typ := f.Type
		if typ == "" {
			typ = FeeOther
		}
		reported[typ] = true
		d := FeeDef{Type: typ, Basis: f.Basis, Rate: f.Rate, Side: f.Side, Min: f.Min, Max: f.Max, Currency: f.Currency}
		if d.Currency == "" {
			d.Currency = s.FeeCurrency
		}
		for _, opt := range [3]struct {
			src Rate
			dst **float64
		}{{f.Close, &d.Close}, {f.CloseToday, &d.CloseToday}, {f.Maker, &d.Maker}} {
			if opt.src.Set {
				v := opt.src.V
				*opt.dst = &v
			}
		}
		for i := range lower {
			if !used[i] && feeTypeOf(&lower[i]) == typ {
				used[i] = true
				d.Name, d.Round, d.RoundMode = lower[i].Name, lower[i].Round, lower[i].RoundMode
				break
			}
		}
		if d.Name == "" {
			d.Name = typ
			for n := 1; taken[d.Name]; n++ {
				if d.Name = "venue_" + typ; n > 1 {
					d.Name = fmt.Sprintf("venue_%s_%d", typ, n)
				}
			}
			taken[d.Name] = true
		}
		res = append(res, d)
	}
	for i := range lower {
		typ := feeTypeOf(&lower[i])
		switch {
		case used[i]:
		case reported[typ] || (len(s.Fees) > 0 && s.FeeSource == SourceAccount):
			res = append(res, toggle{lower[i].Name, true})
		case typ == FeeTax && s.StampDuty != Unknown:
			res = append(res, toggle{lower[i].Name, s.StampDuty == No})
		case typ == FeeTransfer && s.TransferFee != Unknown:
			res = append(res, toggle{lower[i].Name, s.TransferFee == No})
		}
	}
	return res
}

// decodeDef strictly decodes a (partial or merged) rule body; a nil or empty node is an
// empty body.
func decodeDef(n *yaml.Node) (*ruleDef, error) {
	def := &ruleDef{}
	n = unwrap(n)
	if n == nil || n.Kind == 0 || n.Tag == "!!null" {
		return def, nil
	}
	data, err := yaml.Marshal(n)
	if err != nil {
		return nil, err
	}
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	if err := dec.Decode(def); err != nil {
		return nil, err
	}
	return def, nil
}

// unwrap strips document and alias wrappers.
func unwrap(n *yaml.Node) *yaml.Node {
	for n != nil {
		switch {
		case n.Kind == yaml.DocumentNode && len(n.Content) > 0:
			n = n.Content[0]
		case n.Kind == yaml.AliasNode:
			n = n.Alias
		default:
			return n
		}
	}
	return nil
}

func cloneNode(n *yaml.Node) *yaml.Node {
	n = unwrap(n)
	if n == nil {
		return nil
	}
	c := *n
	c.Anchor, c.Alias = "", nil
	c.Content = make([]*yaml.Node, len(n.Content))
	for i, ch := range n.Content {
		c.Content[i] = cloneNode(ch)
	}
	return &c
}

// mergeNode returns dst overlaid with src without changing either. Mappings merge key by
// key; sequences whose items all carry a "name" key merge by name (new names append);
// everything else in src replaces dst.
func mergeNode(dst, src *yaml.Node) *yaml.Node {
	dst, src = unwrap(dst), unwrap(src)
	if src == nil || src.Kind == 0 {
		return cloneNode(dst)
	}
	if dst == nil || dst.Kind == 0 {
		return cloneNode(src)
	}
	switch {
	case dst.Kind == yaml.MappingNode && src.Kind == yaml.MappingNode:
		out := cloneNode(dst)
		for i := 0; i+1 < len(src.Content); i += 2 {
			key, found := src.Content[i].Value, false
			for j := 0; j+1 < len(out.Content); j += 2 {
				if out.Content[j].Value == key {
					out.Content[j+1], found = mergeNode(out.Content[j+1], src.Content[i+1]), true
					break
				}
			}
			if !found {
				out.Content = append(out.Content, cloneNode(src.Content[i]), cloneNode(src.Content[i+1]))
			}
		}
		return out
	case dst.Kind == yaml.SequenceNode && src.Kind == yaml.SequenceNode && len(src.Content) > 0 && named(dst) && named(src):
		out := cloneNode(dst)
		for _, item := range src.Content {
			name, found := itemName(item), false
			for j, have := range out.Content {
				if itemName(have) == name {
					out.Content[j], found = mergeNode(have, item), true
					break
				}
			}
			if !found {
				out.Content = append(out.Content, cloneNode(item))
			}
		}
		return out
	}
	return cloneNode(src)
}

func named(seq *yaml.Node) bool {
	for _, item := range seq.Content {
		if itemName(item) == "" {
			return false
		}
	}
	return true
}

func itemName(item *yaml.Node) string {
	item = unwrap(item)
	if item == nil || item.Kind != yaml.MappingNode {
		return ""
	}
	for i := 0; i+1 < len(item.Content); i += 2 {
		if item.Content[i].Value == "name" {
			return item.Content[i+1].Value
		}
	}
	return ""
}
