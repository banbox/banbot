package config

import (
	"fmt"
	"maps"
	"slices"
	"strings"

	utils2 "github.com/banbox/banexg/utils"
)

// UniverseConfig describes how the instruments of one market are chosen at one point in time. It is written as
// `universe` under a market (the default of every policy on that market) or under a run_policy (it overrides the
// market's). A universe is one producer plus an optional ranking and filters:
//
//	universe: {symbols: [AAPL, MSFT]}                              # explicit list
//	universe: {index: 000300.SH, top_by: amount, max: 50}          # index members at the refresh time, ranked
//	universe: {future: {product: rb, mode: main}}                  # dominant contract of a futures product
//	universe: {top_by: amount, max: 100, min_value: 1e6, back_period: 20d}  # the market's most traded instruments
//	universe: {producer: MyProducer, args: {...}, filters: [{name: AgeFilter, min: 30}]}
//
// At most one producer (`symbols`, `index`, `future`, `producer`) is set; none = every instrument the market
// lists. Pairs written under `pairs` are the other way to name instruments and win over a universe of the same
// market (see doc/project/03_exchange_goods.md).
//
// 品种池：一个 producer（symbols/index/future/producer，都不写=市场内全部上市品种）+ 可选排序 + 过滤器。
type UniverseConfig struct {
	// Symbols is an explicit list of instrument names of the market.
	Symbols []string `yaml:"symbols,omitempty,flow" mapstructure:"symbols" doc:"Explicit instrument list producer; an unknown name is an error. At most one of symbols/index/future/producer." doc_zh:"显式品种列表 producer，名字写错报错；symbols/index/future/producer 至多写一个"`
	// Index is the id of an index whose members at the refresh time are the candidates ("000300.SH", or the full
	// membership group id "index:000300.SH").
	Index string `yaml:"index,omitempty" mapstructure:"index" doc:"Index id whose members at the refresh time are the candidates (e.g. 000300.SH); members change over time in backtests." doc_zh:"指数 id，候选为刷新时刻的指数成分（如 000300.SH），回测中随时间变化"`
	// Future selects the contracts of a futures product through the data venue's contract chain.
	Future *FutureUniverseConfig `yaml:"future,omitempty" mapstructure:"future" doc:"Futures product producer (contract chain of the data venue); see the future sub-keys." doc_zh:"期货品种 producer（经行情场所的合约链选择合约），见 future 子键"`
	// Producer names a producer registered with goods.RegisterProducer (or a pair filter that can produce, e.g.
	// MembershipFilter); Args are its settings.
	Producer string                 `yaml:"producer,omitempty" mapstructure:"producer" doc:"Name of a producer registered with goods.RegisterProducer (or a pair filter that can produce, e.g. MembershipFilter)." doc_zh:"goods.RegisterProducer 注册的自定义 producer 名（或可产出品种的过滤器，如 MembershipFilter）"`
	Args     map[string]interface{} `yaml:"args,omitempty" mapstructure:"args" doc:"Settings passed to the producer; only valid together with producer." doc_zh:"传给 producer 的参数；仅可与 producer 同时使用"`

	// TopBy ranks the candidates by their average turnover over BackPeriod, from the stored bars of their
	// family: amount / quote (turnover in the quote currency) or volume. Max keeps the first N, MinValue drops
	// the ones below it (turnover in the account base currency; for `volume`, in units).
	TopBy      string  `yaml:"top_by,omitempty" mapstructure:"top_by" doc:"Rank candidates by average turnover over back_period from stored bars: amount / quote (quote-currency turnover) / volume; empty = no ranking." doc_zh:"按 back_period 内平均成交额从已存 K 线排名：amount / quote（计价币成交额）/ volume；为空不排名"`
	Max        int     `yaml:"max,omitempty" mapstructure:"max" doc:"Keep the first N after ranking; 0 = no limit. Needs top_by to rank." doc_zh:"排名后保留前 N 个，0=不限；排名需配合 top_by"`
	MinValue   float64 `yaml:"min_value,omitempty" mapstructure:"min_value" doc:"Drop candidates whose average turnover is below this, in the account base currency (units for top_by volume); needs top_by." doc_zh:"平均成交额下限，以账户基础货币计（top_by 为 volume 时为数量）；须配合 top_by"`
	BackPeriod string  `yaml:"back_period,omitempty" mapstructure:"back_period" doc:"Look-back window of the ranking as a number plus unit (e.g. 20d, 4h), counted in the market trading days; needs top_by." doc_zh:"排名回看窗口，数字加单位（如 20d、4h），按本市场交易日计；须配合 top_by"`

	// Filters run after the producer and the ranking, in order (pair filters, including the fundamentals and
	// membership filters).
	Filters []*CommonPairFilter `yaml:"filters,omitempty" mapstructure:"filters" doc:"Pair filters applied in order after the producer and the ranking (each needs name; other keys are the filter settings)." doc_zh:"在 producer 与排名之后依次应用的品种过滤器（每项须有 name，其余键为过滤器参数）"`

	// More collects keys this version does not know; Normalize rejects them.
	More map[string]interface{} `yaml:",inline" mapstructure:",remain"`
}

// FutureUniverseConfig selects futures contracts.
type FutureUniverseConfig struct {
	// Product is the product code ("rb", "ES"); Products lists several.
	Product  string   `yaml:"product,omitempty" mapstructure:"product" doc:"Single product code (e.g. rb, ES); at least one of product/products is required." doc_zh:"单个期货品种代码（如 rb、ES）；product 与 products 至少写一个"`
	Products []string `yaml:"products,omitempty,flow" mapstructure:"products" doc:"Several product codes; merged with product, de-duplicated in written order." doc_zh:"多个期货品种代码，与 product 合并并按书写顺序去重"`
	// Mode: main = the dominant contract of each product (default); chain = the listed contracts ascending by expiry.
	Mode string `yaml:"mode,omitempty" mapstructure:"mode" doc:"main = dominant contract of each product (default; continuous contract when the market has one); chain = listed contracts ascending by expiry." doc_zh:"main=各品种主力合约（默认；市场有连续合约时产出连续合约）；chain=按到期升序的合约链"`
	// Depth limits chain mode to the N nearest contracts (0 = all).
	Depth int `yaml:"depth,omitempty" mapstructure:"depth" doc:"Keep only the N nearest contracts in chain mode; 0 = all. Not allowed in main mode." doc_zh:"chain 模式只取最近 N 个合约，0=全部；main 模式不可设置"`
	// MinDays drops contracts that expire within N days (chain mode; 0 = keep).
	MinDays int `yaml:"min_days,omitempty" mapstructure:"min_days" doc:"Drop contracts expiring within N days in chain mode; 0 = keep all. Not allowed in main mode." doc_zh:"chain 模式剔除 N 天内到期的合约，0=保留；main 模式不可设置"`

	More map[string]interface{} `yaml:",inline" mapstructure:",remain"`
}

// Values of UniverseConfig.TopBy and FutureUniverseConfig.Mode.
const (
	TopByAmount = "amount"
	TopByQuote  = "quote"
	TopByVolume = "volume"

	FutureModeMain  = "main"
	FutureModeChain = "chain"
)

// UniverseTopBys are the rankings a universe knows.
var UniverseTopBys = []string{TopByAmount, TopByQuote, TopByVolume}

// FutureModes are the modes of a futures universe.
var FutureModes = []string{FutureModeMain, FutureModeChain}

// FutureProducts lists the products of the futures universe, de-duplicated, in written order.
func (f *FutureUniverseConfig) FutureProducts() []string {
	var res []string
	for _, item := range append([]string{f.Product}, f.Products...) {
		if item = strings.TrimSpace(item); item != "" && !slices.Contains(res, item) {
			res = append(res, item)
		}
	}
	return res
}

// ProducerKind names the producer the universe selects: symbols / index / future / producer / listed (none).
func (u *UniverseConfig) ProducerKind() string {
	switch {
	case u == nil:
		return ""
	case len(u.Symbols) > 0:
		return "symbols"
	case u.Index != "":
		return "index"
	case u.Future != nil:
		return "future"
	case u.Producer != "":
		return "producer"
	}
	return "listed"
}

// Clone returns an independent copy.
func (u *UniverseConfig) Clone() *UniverseConfig {
	if u == nil {
		return nil
	}
	return cloneConfigValue(u).(*UniverseConfig)
}

// Normalize validates the universe and trims its names. path is the location in the configuration, e.g.
// "markets.us_stock.universe".
func (u *UniverseConfig) Normalize(path string) error {
	if u == nil {
		return nil
	}
	if len(u.More) > 0 {
		return invalidf("%s: unknown key %q, expected: symbols, index, future, producer, args, top_by, max, min_value, back_period, filters",
			path, slices.Sorted(maps.Keys(u.More))[0])
	}
	for i, name := range u.Symbols {
		if u.Symbols[i] = strings.TrimSpace(name); u.Symbols[i] == "" {
			return invalidf("%s.symbols[%d]: an instrument name is required", path, i)
		}
	}
	u.Index, u.Producer = strings.TrimSpace(u.Index), strings.TrimSpace(u.Producer)
	var kinds []string
	for _, item := range []struct {
		name string
		set  bool
	}{{"symbols", len(u.Symbols) > 0}, {"index", u.Index != ""}, {"future", u.Future != nil}, {"producer", u.Producer != ""}} {
		if item.set {
			kinds = append(kinds, item.name)
		}
	}
	if len(kinds) > 1 {
		return invalidf("%s: set at most one producer, got %s", path, strings.Join(kinds, " and "))
	}
	if len(u.Args) > 0 && u.Producer == "" {
		return invalidf("%s.args needs `producer`", path)
	}
	if u.Future != nil {
		if err := u.Future.normalize(path + ".future"); err != nil {
			return err
		}
	}
	u.TopBy = strings.ToLower(strings.TrimSpace(u.TopBy))
	if u.TopBy != "" && !slices.Contains(UniverseTopBys, u.TopBy) {
		return invalidf("%s.top_by: unknown ranking %q, expected one of: %s", path, u.TopBy, strings.Join(UniverseTopBys, ", "))
	}
	if u.Max < 0 || u.MinValue < 0 {
		return invalidf("%s: max and min_value must not be negative", path)
	}
	if u.TopBy == "" && (u.MinValue > 0 || u.BackPeriod != "") {
		return invalidf("%s: min_value and back_period need top_by", path)
	}
	if u.BackPeriod != "" {
		if secs, err := utils2.TFToSecSafe(u.BackPeriod); err != nil || secs <= 0 {
			return invalidf("%s.back_period: bad period %q, want a number and a unit like 20d or 4h", path, u.BackPeriod)
		}
	}
	for i, item := range u.Filters {
		if item == nil || strings.TrimSpace(item.Name) == "" {
			return invalidf("%s.filters[%d]: a filter name is required", path, i)
		}
	}
	return nil
}

func (f *FutureUniverseConfig) normalize(path string) error {
	if len(f.More) > 0 {
		return invalidf("%s: unknown key %q, expected: product, products, mode, depth, min_days", path, slices.Sorted(maps.Keys(f.More))[0])
	}
	if len(f.FutureProducts()) == 0 {
		return invalidf("%s: `product` (or `products`) is required", path)
	}
	f.Mode = strings.ToLower(strings.TrimSpace(f.Mode))
	if f.Mode == "" {
		f.Mode = FutureModeMain
	}
	if !slices.Contains(FutureModes, f.Mode) {
		return invalidf("%s.mode: unknown mode %q, expected one of: %s", path, f.Mode, strings.Join(FutureModes, ", "))
	}
	if f.Depth < 0 || f.MinDays < 0 {
		return invalidf("%s: depth and min_days must not be negative", path)
	}
	if f.Mode == FutureModeMain && (f.Depth > 0 || f.MinDays > 0) {
		return invalidf("%s: depth and min_days apply to mode chain only", path)
	}
	return nil
}

// UniverseOf returns the universe that applies to a policy on a market: the policy's own, else the market's.
// nil = neither is configured.
func (c *Config) UniverseOf(policy *RunPolicyConfig, label string) *UniverseConfig {
	if policy != nil && policy.Universe != nil {
		return policy.Universe
	}
	if c != nil {
		if market := c.Markets[label]; market != nil {
			return market.Universe
		}
	}
	return nil
}

// normalizeUniverses validates every `universe` of the markets and policies.
func (c *Config) normalizeUniverses() error {
	for _, label := range c.MarketLabels() {
		if market := c.Markets[label]; market != nil {
			if err := market.Universe.Normalize("markets." + label + ".universe"); err != nil {
				return err
			}
		}
	}
	for i, policy := range c.Policies {
		if policy == nil || !policy.IsEngine(EngineTimeSeries) {
			continue
		}
		if err := policy.Universe.Normalize(fmt.Sprintf("run_policy[%d].universe", i)); err != nil {
			return err
		}
	}
	return nil
}
