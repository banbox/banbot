package goods

import (
	"context"
	"errors"

	"github.com/banbox/banbot/internal/registry"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	exgmarket "github.com/banbox/banbot/exg/market"
	"github.com/banbox/banbot/orm/download"
	"github.com/banbox/banbot/orm/refdata"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/go-viper/mapstructure/v2"
)

// Filter is one stage of the pair filter chain. Apply narrows (or reorders) the pairs of one market as of
// timeMS; ctx carries the runtime-owned state it reads (symbols, history, exchange metadata). A filter that only
// transforms the list ignores ctx, which FilterPairs always supplies.
type Filter interface {
	GetName() string
	IsDisable() bool
	Apply(ctx *FilterContext, pairs []string, timeMS int64) ([]string, *errs.Error)
}

// FilterContext binds pair filters to one runtime's typed state. Filters use
// these concrete fields directly; there is no package-level selection state.
type FilterContext struct {
	// Env is the runtime's shared handles; Env.Config.DataDir() is the data directory. Pair selection runs per
	// market (Env.Markets): each market produces and filters its own instruments from its data venue, and the
	// results are joined in label order.
	*rtenv.Env
	// Market and Exchange scope the dependencies to one market (its data venue). The package sets them while it
	// walks the markets; a caller sets Exchange only to work on one venue directly.
	Market   *exgmarket.MarketCtx
	Exchange banexg.BanExchange
	ShowLog  bool
	// AllowRetiredPairs (factor Weights backtests only): static pairs the exchange no longer lists stay in the pool
	// when the catalog has their data inside the backtest window (download.RetiredSymbolReplayable).
	AllowRetiredPairs bool
	// Refs caches the reference data point-in-time filters read (group memberships, fundamentals) across the
	// refreshes of one runtime. nil = every refresh reads what it needs from the storage again.
	Refs *RefData
	// FX converts the quote currency of an instrument into the account base currency as of a time (min_value of
	// a turnover ranking is in the base currency). nil = the rates stored in the runtime's storage.
	FX refdata.FXRateFunc
	// LoadBars replaces the stored-bar reader of turnover rankings (research and tests). nil = the stored bars,
	// downloaded first when the runtime allows it.
	LoadBars BarLoader
	// SkippedPairs is set by RefreshPairList (AllowRetiredPairs only): static pairs with no stored data inside
	// the backtest window (retired before it / listed after it) that were left out of the pool (BtFeatureLevel 9).
	SkippedPairs []download.SkippedPair
}

// BarLoader hands the last num bars of timeframe tf that ended before endMS of every symbol to handle (symbols
// without bars may be left out).
type BarLoader func(deps *FilterContext, symbols []string, tf string, num int, endMS int64, handle func(symbol string, bars []*banexg.Kline)) *errs.Error

// ConfigValidator is implemented by filters that check their configuration: CreateFilter calls it after
// decoding, so a bad pair filter is reported when the filters are built, not at the first refresh.
type ConfigValidator interface {
	Validate() *errs.Error
}

type BaseFilter struct {
	Name       string `yaml:"name" mapstructure:"name"`
	Disable    bool   `yaml:"disable" mapstructure:"disable,omitempty"`
	AllowEmpty bool
}

// VolumePairFilter Used to represent a configuration that sorts all trading pairs in reverse order by volume value 用于表示按成交量价值倒序排序所有交易对的配置
type VolumePairFilter struct {
	BaseFilter
	Limit      int     `yaml:"limit" mapstructure:"limit,omitempty"` // The number of returned results is limited to the first 100 返回结果的数量限制，取前100个
	LimitRate  float64 `yaml:"limit_rate" mapstructure:"limit_rate"`
	MinValue   float64 `yaml:"min_value" mapstructure:"min_value,omitempty"`     // Minimum volume value 最低成交量价值
	CacheSecs  int     `yaml:"cache_secs" mapstructure:"cache_secs,omitempty"`   // Cache time, in seconds 缓存时间，以秒为单位
	BackPeriod string  `yaml:"back_period" mapstructure:"back_period,omitempty"` // The time period for calculating the volume, in trading time of the market (20d = 20 trading days) 计算成交量的时间周期
	// TopBy chooses the ranking value: "" = close * volume of each bar, amount / quote = the turnover stored with
	// the bar (falling back to close * volume), volume = traded volume. MinValue is in the account base currency
	// (units for volume).
	TopBy string `yaml:"top_by" mapstructure:"top_by,omitempty"`
}

/*
PriceFilter The price filter configuration 价格过滤器配置结构体
Precision: 0.001，Filter trading pairs by price precision, and the minimum unit of price change is 0.1% by default 按价格精度过滤交易对，默认要求价格变动最小单位是0.1%
Min: Lowest price 最低价格
Max: Highest price 最高价格
MaxUnitValue: The value of the maximum allowable unit price change (for the pricing currency, it is generally USDT). 最大允许的单位价格变动对应的价值(针对定价货币，一般是USDT)。
*/
type PriceFilter struct {
	BaseFilter
	MaxUnitValue float64 `yaml:"max_unit_value" mapstructure:"max_unit_value,omitempty"`
	Precision    float64 `yaml:"precision" mapstructure:"precision,omitempty"`
	Min          float64 `yaml:"min" mapstructure:"min,omitempty"`
	Max          float64 `yaml:"max" mapstructure:"max,omitempty"`
}

// RateOfChangeFilter 一段时间内(high-low)/low比值
type RateOfChangeFilter struct {
	BaseFilter
	BackDays  int     `yaml:"back_days" mapstructure:"back_days,omitempty"`   // 回顾的K线天数
	Min       float64 `yaml:"min" mapstructure:"min,omitempty"`               // 最小价格变动比率
	Max       float64 `yaml:"max" mapstructure:"max,omitempty"`               // 最大价格变动比率
	CacheSecs int     `yaml:"cache_secs" mapstructure:"cache_secs,omitempty"` // 缓存时间，秒
}

// 流动性过滤器。
type SpreadFilter struct {
	BaseFilter
	MaxRatio float32 `yaml:"max_ratio" mapstructure:"max_ratio,omitempty"` // 公式：1-bid/ask，买卖价差占价格的最大比率
}

type CorrelationFilter struct {
	BaseFilter
	Min       float64 `yaml:"min" mapstructure:"min,omitempty"`
	Max       float64 `yaml:"max" mapstructure:"max,omitempty"`
	Timeframe string  `yaml:"timeframe" mapstructure:"timeframe,omitempty"`
	BackNum   int     `yaml:"back_num" mapstructure:"back_num,omitempty"`
	TopN      int     `yaml:"top_n" mapstructure:"top_n"`
	TopRate   float64 `yaml:"top_rate" mapstructure:"top_rate"`
	Sort      string  `yaml:"sort" mapstructure:"sort"`
}

// VolatilityFilter StdDev(ln(close / prev_close)) * sqrt(num)
type VolatilityFilter struct {
	BaseFilter
	BackDays int     `yaml:"back_days" mapstructure:"back_days,omitempty"` // 回顾的K线天数
	Max      float64 `yaml:"max" mapstructure:"max,omitempty"`             // 波动分数最大值
	Min      float64 `yaml:"min" mapstructure:"min,omitempty"`             // 波动分数最小值
}

type BlockFilter struct {
	BaseFilter
	Pairs []string `yaml:"pairs" mapstructure:"pairs,omitempty"`
}

type AgeFilter struct {
	BaseFilter
	Min int `yaml:"min" mapstructure:"min,omitempty"` // 最小上市天数
	Max int `yaml:"max" mapstructure:"max,omitempty"` // 最大上市天数
}

type OffsetFilter struct {
	BaseFilter
	Reverse bool    `yaml:"reverse" mapstructure:"reverse,omitempty"`
	Offset  int     `yaml:"offset" mapstructure:"offset,omitempty"`
	Limit   int     `yaml:"limit" mapstructure:"limit,omitempty"`
	Rate    float64 `yaml:"rate" mapstructure:"rate,omitempty"`
}

type ShuffleFilter struct {
	BaseFilter
	Seed int `yaml:"seed" mapstructure:"seed,omitempty"`
}

// FilterFactory is a function that creates a new filter instance
type FilterFactory func(base BaseFilter) Filter

// filterFactories holds all registered filter factories
var filterFactories = registry.New[string, FilterFactory]("goods.filter")

// RegisterFilter registers a custom filter factory with the given name
// This allows users to create and register their own filters
// Example:
//
//	type MyCustomFilter struct {
//	    goods.BaseFilter
//	    MyParam string `yaml:"my_param" mapstructure:"my_param"`
//	}
//
//	func (f *MyCustomFilter) Filter(pairs []string, timeMS int64) ([]string, *errs.Error) {
//	    // Your custom filter logic here
//	    return pairs, nil
//	}
//
//	func init() {
//	    goods.MustRegisterFilter("MyCustomFilter", func(base goods.BaseFilter) goods.Filter {
//	        return &MyCustomFilter{BaseFilter: base}
//	    })
//	}
func RegisterFilter(name string, factory FilterFactory) error {
	if name == "" {
		return errors.New("filter name must not be empty")
	}
	if factory == nil {
		return errors.New("filter factory must not be nil")
	}
	return filterFactories.Register(name, factory)
}

// MustRegisterFilter is RegisterFilter for init-time registration; it panics on error.
func MustRegisterFilter(name string, factory FilterFactory) {
	if err := RegisterFilter(name, factory); err != nil {
		panic(err)
	}
}

// UnregisterFilter removes a registered filter factory (for tests and plugin reloads).
func UnregisterFilter(name string) { _ = filterFactories.Unregister(name) }

// GetFilterFactory returns the factory function for a given filter name
func GetFilterFactory(name string) (FilterFactory, bool) { return filterFactories.Lookup(name) }

// CreateFilter creates a filter instance from config using the registry
func CreateFilter(cfg *config.CommonPairFilter, allowEmpty bool) (Filter, *errs.Error) {
	if cfg == nil {
		return nil, errs.NewMsg(errs.CodeParamRequired, "filter config is required")
	}
	base := BaseFilter{Name: cfg.Name, AllowEmpty: allowEmpty}

	// Try to get from registry first
	if factory, ok := GetFilterFactory(cfg.Name); ok {
		filter := factory(base)
		// Squash so that BaseFilter fields (e.g. `disable`) decode from the flat yaml items.
		dec, err := mapstructure.NewDecoder(&mapstructure.DecoderConfig{Squash: true, Result: &filter})
		if err == nil {
			err = dec.Decode(cfg.Items)
		}
		if err != nil {
			return nil, errs.New(errs.CodeUnmarshalFail, err)
		}
		if validator, ok := filter.(ConfigValidator); ok {
			if err := validator.Validate(); err != nil {
				return nil, err
			}
		}
		return filter, nil
	}

	return nil, errs.NewMsg(errs.CodeParamInvalid, "unknown symbol filter: %s", cfg.Name)
}

// init registers all built-in filters
func init() {
	// Register all built-in filters
	RegisterFilter("AgeFilter", func(base BaseFilter) Filter {
		return &AgeFilter{BaseFilter: base}
	})
	RegisterFilter("VolumePairList", func(base BaseFilter) Filter {
		return &VolumePairFilter{BaseFilter: base}
	})
	RegisterFilter("PriceFilter", func(base BaseFilter) Filter {
		return &PriceFilter{BaseFilter: base}
	})
	RegisterFilter("RateOfChangeFilter", func(base BaseFilter) Filter {
		return &RateOfChangeFilter{BaseFilter: base}
	})
	RegisterFilter("VolatilityFilter", func(base BaseFilter) Filter {
		return &VolatilityFilter{BaseFilter: base}
	})
	RegisterFilter("SpreadFilter", func(base BaseFilter) Filter {
		return &SpreadFilter{BaseFilter: base}
	})
	RegisterFilter("OffsetFilter", func(base BaseFilter) Filter {
		return &OffsetFilter{BaseFilter: base}
	})
	RegisterFilter("ShuffleFilter", func(base BaseFilter) Filter {
		return &ShuffleFilter{BaseFilter: base}
	})
	RegisterFilter("CorrelationFilter", func(base BaseFilter) Filter {
		return &CorrelationFilter{BaseFilter: base}
	})
	RegisterFilter("BlockFilter", func(base BaseFilter) Filter {
		return &BlockFilter{BaseFilter: base}
	})
}

func (f *BaseFilter) IsDisable() bool {
	return f.Disable
}

func (f *BaseFilter) GetName() string {
	return f.Name
}

// errNoContext reports a filter applied without its FilterContext.
func errNoContext(name string) *errs.Error {
	return errs.NewMsg(core.ErrRunTime, "pair filter %s requires runtime dependencies", name)
}

// context is the runtime's cancellation context (see rtenv.Env.Context); a nil FilterContext has none.
func (d *FilterContext) context() context.Context {
	var env *rtenv.Env
	if d != nil {
		env = d.Env
	}
	return env.Context()
}
