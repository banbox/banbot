package rule

import (
	"encoding/json"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"sort"
	"strings"
	"time"
	_ "time/tzdata" // fee schedules are dated in the profile's time zone
)

// ruleDef is the body of a rule layer and, fully merged, the declaration of a RuleSet.
type ruleDef struct {
	Multiplier  float64      `rule:"multiplier"`
	Tradability Tradability  `rule:"tradability"`
	Sizing      Sizing       `rule:"sizing"`
	Fees        []FeeDef     `rule:"fees"`
	Margin      Margin       `rule:"margin"`
	Settlement  Settlement   `rule:"settlement"`
	Position    PositionMode `rule:"position"`
}

// Tree is the decoded form of a rule body: nested map[string]any, []any and scalars (string, bool, float64 or
// an integer type, nil), as a YAML or JSON document decodes. The package merges and decodes trees; turning
// text into a tree is the job of package market/rule/profile.
type Tree = map[string]any

// ProfileDoc is a parsed profile document, before any validation across layers.
type ProfileDoc struct {
	Name     string
	Extends  string
	Desc     string
	Timezone string
	Default  Tree
	Rules    []RuleDoc
	// Capabilities declares what the engine supports for the profile's markets; nil on a profile that does not
	// declare it (an extending profile then inherits the base's).
	Capabilities *Capabilities
}

// Capabilities is the static declaration of what is supported for the markets of a profile. It lives with the
// profile so a new profile has to say it. The flags state that the engine has a path for the capability (the
// data of a particular database is reported by the read model's coverage queries); Evidence names the tests that
// exercise the market, and the maturity is derived from it.
type Capabilities struct {
	AdjFactors   bool // price adjustment factors and corporate actions
	Continuous   bool // continuous (rolled) contract series
	Options      bool // option chains
	Fundamentals bool // fundamentals statements (point-in-time)
	Evidence     Evidence
}

// Evidence lists tests as "<package dir>:<TestName>", for example "entry:TestE2EAShares".
type Evidence struct {
	E2E   []string // end-to-end or equivalence runs of the market on a real database
	Rules []string // tests that pin the rule values of the profile against their sources
	// Paper lists tests that run the market through the paper (simulated venue) account path: admission, the
	// market-state guards of the simulated fills, fees and the ledger. They say nothing about a real broker's
	// order placement, and they do not change the maturity.
	Paper []string
}

// Maturity levels derived from the evidence of a profile.
const (
	MaturityVerified      = "verified"       // an end-to-end or equivalence test runs the market
	MaturityRulesVerified = "rules_verified" // only the rule values are pinned by tests
	MaturityDeclared      = "declared"       // declared, without tests
)

// Maturity derives the verification status from the evidence.
func (c *Capabilities) Maturity() string {
	switch {
	case c == nil || len(c.Evidence.E2E) == 0 && len(c.Evidence.Rules) == 0:
		return MaturityDeclared
	case len(c.Evidence.E2E) == 0:
		return MaturityRulesVerified
	}
	return MaturityVerified
}

func (c *Capabilities) clone() *Capabilities {
	if c == nil {
		return nil
	}
	out := *c
	out.Evidence.E2E = append([]string(nil), c.Evidence.E2E...)
	out.Evidence.Rules = append([]string(nil), c.Evidence.Rules...)
	out.Evidence.Paper = append([]string(nil), c.Evidence.Paper...)
	return &out
}

// RuleDoc is one rule of a profile: the instruments it matches and the rule body it sets.
type RuleDoc struct {
	Match Match
	Set   Tree
}

// Match selects instruments. Every field that is set must match; a list matches any of its values.
type Match struct {
	Symbol  []string
	Product []string
	Asset   []string
	Scope   []string
	Kind    []string
	Inverse *bool
}

func has(list []string, v string) bool {
	for _, x := range list {
		if x == v {
			return true
		}
	}
	return false
}

func (m *Match) matches(s *Spec) bool {
	return (len(m.Symbol) == 0 || has(m.Symbol, s.Symbol)) &&
		(len(m.Product) == 0 || has(m.Product, s.Product)) &&
		(len(m.Asset) == 0 || has(m.Asset, s.Asset)) &&
		(len(m.Scope) == 0 || has(m.Scope, s.Scope)) &&
		(len(m.Kind) == 0 || has(m.Kind, s.Kind)) &&
		(m.Inverse == nil || *m.Inverse == s.Inverse)
}

// Layer tiers, least specific first. Spec facts sit between tierProduct and tierSymbol.
const (
	tierClass = iota
	tierProduct
	tierSymbol
)

// rank orders the layers a spec matches: tier, then the number of class fields matched.
func (m *Match) rank() (tier, fields int) {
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
	match        Match
	set          Tree
	tier, fields int
}

// profile is an immutable, validated profile. Load replaces it rather than changing it.
type profile struct {
	name   string
	desc   string
	caps   *Capabilities
	loc    *time.Location
	def    Tree
	layers []layer // in declaration order
}

// Patch is a validated partial rule body (the content of a rule's "set"), used as the instrument-level
// override in Spec.Override.
type Patch struct{ tree Tree }

// NewPatch validates a rule body such as {sizing: {lot: 200}} and returns it as a patch. Unknown keys and
// invalid values are an error. The tree is copied.
func NewPatch(body Tree) (*Patch, error) {
	if _, err := decodeDef(body); err != nil {
		return nil, fmt.Errorf("rule: parse patch: %w", err)
	}
	return &Patch{tree: cloneTree(body).(Tree)}, nil
}

// MergePatches layers patches: a later one overrides an earlier one key by key (the merge the profile layers use).
// nil patches are skipped; the result is nil when none is left.
func MergePatches(patches ...*Patch) *Patch {
	var tree Tree
	for _, p := range patches {
		if p == nil || p.tree == nil {
			continue
		}
		tree = mergeTree(tree, p.tree)
	}
	if tree == nil {
		return nil
	}
	return &Patch{tree: tree}
}

// String is the patch as a single-line YAML flow document such as {sizing: {lot: 200}}, the form
// profile.ParsePatch reads back; "" for nil. Keys are sorted.
func (p *Patch) String() string {
	if p == nil || p.tree == nil {
		return ""
	}
	var sb strings.Builder
	writeFlow(&sb, p.tree)
	return sb.String()
}

// writeFlow writes a tree as YAML flow text. Plain words stay unquoted; every other string is a JSON string,
// which is a valid double-quoted YAML scalar.
func writeFlow(sb *strings.Builder, v any) {
	switch x := v.(type) {
	case map[string]any:
		sb.WriteByte('{')
		for i, k := range slices.Sorted(maps.Keys(x)) {
			if i > 0 {
				sb.WriteString(", ")
			}
			writeFlowString(sb, k)
			sb.WriteString(": ")
			writeFlow(sb, x[k])
		}
		sb.WriteByte('}')
	case []any:
		sb.WriteByte('[')
		for i, e := range x {
			if i > 0 {
				sb.WriteString(", ")
			}
			writeFlow(sb, e)
		}
		sb.WriteByte(']')
	case string:
		writeFlowString(sb, x)
	case nil:
		sb.WriteString("null")
	default:
		data, err := json.Marshal(x)
		if err != nil {
			data = []byte("null")
		}
		sb.Write(data)
	}
}

func writeFlowString(sb *strings.Builder, s string) {
	if plainWord(s) {
		sb.WriteString(s)
		return
	}
	data, _ := json.Marshal(s)
	sb.Write(data)
}

// plainWord reports whether s reads back as the same string when written unquoted: letters, digits, '_' and
// '.', not starting with a digit or '.', and not a YAML keyword.
func plainWord(s string) bool {
	if s == "" || (s[0] >= '0' && s[0] <= '9') || s[0] == '.' {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !(c == '_' || c == '.' || c >= '0' && c <= '9' || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z') {
			return false
		}
	}
	switch strings.ToLower(s) {
	case "true", "false", "null", "yes", "no", "on", "off", "y", "n":
		return false
	}
	return true
}

// validateDoc checks one profile document on its own: a name, and every rule body decodes strictly.
func validateDoc(f *ProfileDoc) error {
	if f.Name == "" {
		return fmt.Errorf("rule: profile without name")
	}
	if _, err := decodeDef(f.Default); err != nil {
		return fmt.Errorf("rule: profile %q default: %w", f.Name, err)
	}
	for i := range f.Rules {
		if _, err := decodeDef(f.Rules[i].Set); err != nil {
			return fmt.Errorf("rule: profile %q rule %d: %w", f.Name, i+1, err)
		}
	}
	return nil
}

// expandDoc turns a validated document into a profile, on top of base (nil for a new profile): the base layers
// first, then the document's own, with the time zone and default body merged over the base's.
func expandDoc(f *ProfileDoc, base *profile) (*profile, error) {
	p := &profile{name: f.Name, loc: time.UTC, desc: f.Desc, caps: f.Capabilities.clone()}
	if base != nil {
		if p.caps == nil {
			p.caps = base.caps
		}
		p.loc, p.def = base.loc, base.def
		if f.Desc == "" {
			p.desc = base.desc
		}
		p.layers = append(p.layers, base.layers...)
	}
	if f.Timezone != "" {
		loc, err := time.LoadLocation(f.Timezone)
		if err != nil {
			return nil, fmt.Errorf("rule: profile %q: %w", f.Name, err)
		}
		p.loc = loc
	}
	p.def = mergeTree(p.def, f.Default)
	for i := range f.Rules {
		r := &f.Rules[i]
		l := layer{match: r.Match, set: cloneTree(r.Set).(Tree)}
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
	tree := p.def
	i := 0
	for ; i < len(hit) && hit[i].tier < tierSymbol; i++ {
		tree = mergeTree(tree, hit[i].set)
	}
	facts, err := specFacts(spec, tree)
	if err != nil {
		return nil, err
	}
	tree = mergeTree(tree, facts)
	for ; i < len(hit); i++ {
		tree = mergeTree(tree, hit[i].set)
	}
	if spec.Override != nil {
		tree = mergeTree(tree, spec.Override.tree)
	}
	return decodeDef(tree)
}

// specFacts is the rule layer made of the known facts of a Spec. lower is the merge of the layers below it
// (default, class and product rules): the fee facts are written against its fee components.
func specFacts(s *Spec, lower Tree) (Tree, error) {
	type tradability struct {
		SellLockDays *int    `rule:"sell_lock_days,omitempty"`
		ShortAllowed *bool   `rule:"short_allowed,omitempty"`
		PriceLimit   string  `rule:"price_limit,omitempty"`
		LimitUpPct   float64 `rule:"limit_up_pct,omitempty"`
		LimitDownPct float64 `rule:"limit_down_pct,omitempty"`
	}
	type sizing struct {
		Lot         float64    `rule:"lot,omitempty"`
		QtyStep     float64    `rule:"qty_step,omitempty"`
		Fractional  bool       `rule:"fractional,omitempty"`
		OddLot      string     `rule:"odd_lot,omitempty"`
		MinBuyQty   float64    `rule:"min_buy_qty,omitempty"`
		BuyQtyStep  float64    `rule:"buy_qty_step,omitempty"`
		MinQty      float64    `rule:"min_qty,omitempty"`
		MaxQty      float64    `rule:"max_qty,omitempty"`
		MinNotional float64    `rule:"min_notional,omitempty"`
		Tick        float64    `rule:"tick,omitempty"`
		Ticks       []TickBand `rule:"ticks,omitempty"`
	}
	type margin struct {
		Rate             float64 `rule:"rate,omitempty"`
		RateShort        float64 `rule:"rate_short,omitempty"`
		Maint            float64 `rule:"maint,omitempty"`
		MaintShort       float64 `rule:"maint_short,omitempty"`
		Amount           float64 `rule:"amount,omitempty"`
		AmountShort      float64 `rule:"amount_short,omitempty"`
		MaintAmount      float64 `rule:"maint_amount,omitempty"`
		MaintAmountShort float64 `rule:"maint_amount_short,omitempty"`
		MaxLeverage      float64 `rule:"max_leverage,omitempty"`
	}
	type settlement struct {
		CashDays *int   `rule:"cash_days,omitempty"`
		Delivery string `rule:"delivery,omitempty"`
		Accrued  *bool  `rule:"accrued,omitempty"`
	}
	type position struct {
		Cover string `rule:"cover,omitempty"`
	}
	facts := struct {
		Multiplier  float64     `rule:"multiplier,omitempty"`
		Tradability tradability `rule:"tradability"`
		Sizing      sizing      `rule:"sizing"`
		Fees        []any       `rule:"fees,omitempty"`
		Margin      margin      `rule:"margin"`
		Settlement  settlement  `rule:"settlement"`
		Position    position    `rule:"position"`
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
	return encodeTree(reflect.ValueOf(facts)).(map[string]any), nil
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
		Name     string `rule:"name"`
		Disabled bool   `rule:"disabled"`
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

// decodeDef strictly decodes a (partial or merged) rule body; a nil or empty tree is an empty body.
func decodeDef(t Tree) (*ruleDef, error) {
	def := &ruleDef{}
	if len(t) == 0 {
		return def, nil
	}
	if err := decodeTree(t, reflect.ValueOf(def).Elem(), ""); err != nil {
		return nil, err
	}
	return def, nil
}

// cloneTree deep-copies a tree.
func cloneTree(v any) any {
	switch x := v.(type) {
	case map[string]any:
		if x == nil {
			return Tree(nil)
		}
		c := make(map[string]any, len(x))
		for k, e := range x {
			c[k] = cloneTree(e)
		}
		return c
	case []any:
		c := make([]any, len(x))
		for i, e := range x {
			c[i] = cloneTree(e)
		}
		return c
	}
	return v
}

// mergeTree returns dst overlaid with src without changing either. Mappings merge key by key; sequences whose
// items all carry a "name" key merge by name (new names append); everything else in src replaces dst.
func mergeTree(dst, src Tree) Tree {
	if src == nil {
		c, _ := cloneTree(dst).(Tree)
		return c
	}
	if dst == nil {
		return cloneTree(src).(Tree)
	}
	out := cloneTree(dst).(Tree)
	for k, sv := range src {
		if dv, found := out[k]; found {
			out[k] = mergeValue(dv, sv)
		} else {
			out[k] = cloneTree(sv)
		}
	}
	return out
}

func mergeValue(dst, src any) any {
	switch s := src.(type) {
	case map[string]any:
		if d, ok := dst.(map[string]any); ok {
			return mergeTree(d, s)
		}
	case []any:
		if d, ok := dst.([]any); ok && len(s) > 0 && named(d) && named(s) {
			out := cloneTree(d).([]any)
			for _, item := range s {
				name, found := itemName(item), false
				for j, have := range out {
					if itemName(have) == name {
						out[j], found = mergeValue(have, item), true
						break
					}
				}
				if !found {
					out = append(out, cloneTree(item))
				}
			}
			return out
		}
	}
	return cloneTree(src)
}

func named(seq []any) bool {
	for _, item := range seq {
		if itemName(item) == "" {
			return false
		}
	}
	return true
}

func itemName(item any) string {
	m, ok := item.(map[string]any)
	if !ok {
		return ""
	}
	switch n := m["name"].(type) {
	case nil:
		return ""
	case string:
		return n
	default:
		return strings.TrimSpace(fmt.Sprint(n))
	}
}
