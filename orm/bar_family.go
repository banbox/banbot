package orm

import (
	"fmt"
	"strings"
	"sync"

	"github.com/banbox/banexg"
)

// Bar table families. Bars of every instrument are stored raw (unadjusted) in the family of its asset mode:
// table bar_<family>_<tf>, one per stored timeframe. Everything a family differs in is data in this file: its
// columns, how they aggregate, how they scale under price adjustment, which banexg.Kline member feeds them, and
// how its tables are partitioned. Runtime rows stay DataSeries.Values keyed by the column names.

// Adjustment scaling classes of a bar field (see ScaleOfField).
const (
	AdjScaleNone   = 0 // unchanged by adjustment (amounts, counts, open interest, ratios)
	AdjScalePrice  = 1 // multiplied by the price ratio
	AdjScaleVolume = 2 // divided by the share ratio (splits and bonus issues only)
)

// Members of banexg.Kline a bar field can be fed from (BarField.Kline).
const (
	klineOpen      = "open"
	klineHigh      = "high"
	klineLow       = "low"
	klineClose     = "close"
	klineVolume    = "volume"
	klineQuote     = "quote"
	klineBuyVolume = "buy_volume"
	klineTradeNum  = "trade_num"
)

// Members of the daily reference records a bar field can be fed from (BarField.Feed): the price limits of a
// trading day (banexg.PriceLimitFetcher) and its settlement (banexg.SettlementFetcher).
const (
	BarFeedLimitUpper  = "limit.upper"      // PriceLimit.Upper of the bar's trading day
	BarFeedLimitLower  = "limit.lower"      // PriceLimit.Lower of the bar's trading day
	BarFeedLimitRef    = "limit.prev_close" // PriceLimit.PrevClose of the bar's trading day
	BarFeedSettle      = "settle.price"     // Settlement.Price of the bar's trading day
	BarFeedSettleOI    = "settle.oi"        // Settlement.OpenInterest of the bar's trading day
	BarFeedPrevSettle  = "settle.prev"      // Settlement.Price of the previous trading day
	barFeedLimitPrefix = "limit."
)

// Names of the bar families.
const (
	BarFamilyCrypto = "crypto"
	BarFamilyStock  = "stock"
	BarFamilyFuture = "future"
	BarFamilyFX     = "fx"
	BarFamilyBond   = "bond"
)

// Field names of the non-crypto families.
const (
	FieldAmount    = "amount"     // turnover in the quote currency
	FieldPreClose  = "pre_close"  // reference close published by the market (ex-rights on ex-dates)
	FieldLimitUp   = "limit_up"   // limit-up price of the bar's trading day
	FieldLimitDown = "limit_down" // limit-down price of the bar's trading day
	FieldSettle    = "settle"     // settlement price of the trading day (daily bars only)
	FieldPreSettle = "pre_settle" // settlement price of the previous trading day
	FieldFactor    = "factor"     // applied price ratio: adjusted price = raw price * factor (runtime only)
	FieldYield     = "yield"      // yield to maturity (decimal, 0.03 = 3%) quoted by the market at the bar's close
	FieldAccrued   = "accrued"    // accrued interest per 100 of face at the bar's close
)

// BarField is one stored column of a bar family.
type BarField struct {
	Name string
	Type string // "float" or "int"
	Agg  string // aggregation rule when resampling: first / max / min / last / sum
	Adj  int    // AdjScale*
	// Kline names the banexg.Kline member that feeds the column on ingestion, "" when the column comes from
	// another capability (price limits, settlements) or is unknown at ingestion.
	Kline string
	// ZeroFill writes a missing value as zero instead of NULL (columns every venue of the family reports).
	ZeroFill bool
	// Feed names the member of a daily reference record that feeds the column on ingestion (BarFeed*), "" when
	// none does. The record comes from the venue capability its member belongs to (see bar_enrich.go).
	Feed string
	// DayEnd marks a fed value that is only known when its trading day has ended: it is written on the daily
	// bar of that day only, never on intraday bars (that would be look-ahead).
	DayEnd bool

	agg int // barAgg* code of Agg, resolved at init
}

// Aggregation codes of the rules a family column can declare (BarField.Agg).
const (
	barAggOther = iota
	barAggFirst
	barAggLast
	barAggSum
	barAggMax
	barAggMin
)

var barAggCodes = map[string]int{"first": barAggFirst, "last": barAggLast, "sum": barAggSum, "max": barAggMax, "min": barAggMin}

// BarPartition is the physical layout of one family table.
type BarPartition struct {
	Quest      string // QuestDB PARTITION BY unit
	ChunkMS    int64  // TimescaleDB chunk interval
	CompressMS int64  // TimescaleDB: compress chunks older than this
}

// BarFamily describes one table family.
type BarFamily struct {
	Name   string
	Fields []BarField
	// Parts is keyed by stored timeframe (1m, 5m, 15m, 1h, 1d).
	Parts map[string]BarPartition

	byName map[string]*BarField
	names  []string
	extra  []*BarField // the columns after the OHLCV core, in declaration order
	limits []*BarField // the columns fed by the daily price limits (Feed limit.*)
	settle []*BarField // the columns fed by the daily settlements (Feed settle.*)
	quote  string      // the column fed by Kline.Quote, "" when the family has none
}

const dayMS = int64(24 * 60 * 60 * 1000)

var ohlcvBarFields = []BarField{
	{Name: "open", Type: "float", Agg: "first", Adj: AdjScalePrice, Kline: klineOpen},
	{Name: "high", Type: "float", Agg: "max", Adj: AdjScalePrice, Kline: klineHigh},
	{Name: "low", Type: "float", Agg: "min", Adj: AdjScalePrice, Kline: klineLow},
	{Name: "close", Type: "float", Agg: "last", Adj: AdjScalePrice, Kline: klineClose},
	{Name: "volume", Type: "float", Agg: "sum", Adj: AdjScaleVolume, Kline: klineVolume},
}

func barFields(extra ...BarField) []BarField {
	return append(append([]BarField(nil), ohlcvBarFields...), extra...)
}

// barFamilies is the family table. Partitioning follows row density (rows per partition/chunk in the low tens of
// millions at most, so out-of-order writes and compaction stay cheap, and few enough partitions per query):
//   - crypto: ~1.5k symbols x 1440 bars/day (~2M 1m rows/day): 1m by week, 5m/15m by month, 1h/1d by year.
//   - stock: 240-390 1m bars/day x 5-10k symbols (1.3-3.5M rows/day): 1m by week, 5m (0.3-0.7M/day) and 15m by
//     month, 1h (~5M/year) and 1d (~2M/year) by year.
//   - future: ~1k listed contracts x ~550 1m bars/day with night sessions (~0.5M rows/day): 1m and 5m by month,
//     15m and above by year.
//   - fx: a few hundred pairs x 1440 bars x 5 days/week (~0.4M rows/day): 1m by month, 5m and above by year.
//
// TimescaleDB chunks hold a comparable number of rows; chunks older than CompressMS are compressed (segment by
// sid), the delay covering late corrections and extension-column backfills of each timeframe.
var barFamilies = []*BarFamily{
	{
		Name: BarFamilyCrypto,
		Fields: barFields(
			BarField{Name: "quote", Type: "float", Agg: "sum", Adj: AdjScaleNone, Kline: klineQuote, ZeroFill: true},
			BarField{Name: "buy_volume", Type: "float", Agg: "sum", Adj: AdjScaleVolume, Kline: klineBuyVolume, ZeroFill: true},
			BarField{Name: "trade_num", Type: "int", Agg: "sum", Adj: AdjScaleNone, Kline: klineTradeNum, ZeroFill: true},
		),
		Parts: map[string]BarPartition{
			"1m":  {Quest: "WEEK", ChunkMS: 60 * dayMS, CompressMS: 60 * dayMS},
			"5m":  {Quest: "MONTH", ChunkMS: 90 * dayMS, CompressMS: 60 * dayMS},
			"15m": {Quest: "MONTH", ChunkMS: 365 * dayMS, CompressMS: 90 * dayMS},
			"1h":  {Quest: "YEAR", ChunkMS: 730 * dayMS, CompressMS: 180 * dayMS},
			"1d":  {Quest: "YEAR", ChunkMS: 1095 * dayMS, CompressMS: 1095 * dayMS},
		},
	},
	{
		Name: BarFamilyStock,
		Fields: barFields(
			BarField{Name: FieldAmount, Type: "float", Agg: "sum", Adj: AdjScaleNone, Kline: klineQuote},
			BarField{Name: FieldPreClose, Type: "float", Agg: "first", Adj: AdjScalePrice, Feed: BarFeedLimitRef},
			BarField{Name: FieldLimitUp, Type: "float", Agg: "last", Adj: AdjScalePrice, Feed: BarFeedLimitUpper},
			BarField{Name: FieldLimitDown, Type: "float", Agg: "last", Adj: AdjScalePrice, Feed: BarFeedLimitLower},
		),
		Parts: map[string]BarPartition{
			"1m":  {Quest: "WEEK", ChunkMS: 30 * dayMS, CompressMS: 60 * dayMS},
			"5m":  {Quest: "MONTH", ChunkMS: 90 * dayMS, CompressMS: 60 * dayMS},
			"15m": {Quest: "MONTH", ChunkMS: 365 * dayMS, CompressMS: 90 * dayMS},
			"1h":  {Quest: "YEAR", ChunkMS: 730 * dayMS, CompressMS: 180 * dayMS},
			"1d":  {Quest: "YEAR", ChunkMS: 1095 * dayMS, CompressMS: 1095 * dayMS},
		},
	},
	{
		Name: BarFamilyFuture,
		Fields: barFields(
			BarField{Name: FieldAmount, Type: "float", Agg: "sum", Adj: AdjScaleNone, Kline: klineQuote},
			BarField{Name: FieldOpenInterest, Type: "float", Agg: "last", Adj: AdjScaleNone, Feed: BarFeedSettleOI, DayEnd: true},
			BarField{Name: FieldSettle, Type: "float", Agg: "last", Adj: AdjScalePrice, Feed: BarFeedSettle, DayEnd: true},
			BarField{Name: FieldPreSettle, Type: "float", Agg: "first", Adj: AdjScalePrice, Feed: BarFeedPrevSettle},
		),
		Parts: map[string]BarPartition{
			"1m":  {Quest: "MONTH", ChunkMS: 90 * dayMS, CompressMS: 60 * dayMS},
			"5m":  {Quest: "MONTH", ChunkMS: 365 * dayMS, CompressMS: 60 * dayMS},
			"15m": {Quest: "YEAR", ChunkMS: 730 * dayMS, CompressMS: 90 * dayMS},
			"1h":  {Quest: "YEAR", ChunkMS: 1095 * dayMS, CompressMS: 180 * dayMS},
			"1d":  {Quest: "YEAR", ChunkMS: 3650 * dayMS, CompressMS: 1095 * dayMS},
		},
	},
	{
		// bond: the stock layout (exchange-traded and OTC bonds trade in a session with price limits on some
		// markets) plus the quote conventions bonds add. yield and accrued are optional (NULL when the source
		// does not publish them) and are never scaled by price adjustment.
		Name: BarFamilyBond,
		Fields: barFields(
			BarField{Name: FieldAmount, Type: "float", Agg: "sum", Adj: AdjScaleNone, Kline: klineQuote},
			BarField{Name: FieldPreClose, Type: "float", Agg: "first", Adj: AdjScalePrice, Feed: BarFeedLimitRef},
			BarField{Name: FieldLimitUp, Type: "float", Agg: "last", Adj: AdjScalePrice, Feed: BarFeedLimitUpper},
			BarField{Name: FieldLimitDown, Type: "float", Agg: "last", Adj: AdjScalePrice, Feed: BarFeedLimitLower},
			BarField{Name: FieldYield, Type: "float", Agg: "last", Adj: AdjScaleNone},
			BarField{Name: FieldAccrued, Type: "float", Agg: "last", Adj: AdjScaleNone},
		),
		Parts: map[string]BarPartition{
			"1m":  {Quest: "MONTH", ChunkMS: 90 * dayMS, CompressMS: 60 * dayMS},
			"5m":  {Quest: "YEAR", ChunkMS: 365 * dayMS, CompressMS: 60 * dayMS},
			"15m": {Quest: "YEAR", ChunkMS: 730 * dayMS, CompressMS: 90 * dayMS},
			"1h":  {Quest: "YEAR", ChunkMS: 1095 * dayMS, CompressMS: 180 * dayMS},
			"1d":  {Quest: "YEAR", ChunkMS: 3650 * dayMS, CompressMS: 1095 * dayMS},
		},
	},
	{
		Name:   BarFamilyFX,
		Fields: barFields(),
		Parts: map[string]BarPartition{
			"1m":  {Quest: "MONTH", ChunkMS: 90 * dayMS, CompressMS: 60 * dayMS},
			"5m":  {Quest: "YEAR", ChunkMS: 365 * dayMS, CompressMS: 60 * dayMS},
			"15m": {Quest: "YEAR", ChunkMS: 730 * dayMS, CompressMS: 90 * dayMS},
			"1h":  {Quest: "YEAR", ChunkMS: 1095 * dayMS, CompressMS: 180 * dayMS},
			"1d":  {Quest: "YEAR", ChunkMS: 3650 * dayMS, CompressMS: 1095 * dayMS},
		},
	},
}

// barFamilyRule maps an asset mode to its family. Kind "" matches every contract form; the first matching row
// wins, so the more specific rows come first.
type barFamilyRule struct {
	Asset  string
	Kind   string
	Family string
}

// barFamilyRules is the asset -> family mapping. Listed options of non-crypto assets carry open interest and
// settlement like dated futures, so they share that family; an instrument without an asset is crypto, as in the
// catalog.
var barFamilyRules = []barFamilyRule{
	{Asset: banexg.AssetCrypto, Family: BarFamilyCrypto},
	{Asset: banexg.AssetStock, Kind: KindOption, Family: BarFamilyFuture},
	{Asset: banexg.AssetETF, Kind: KindOption, Family: BarFamilyFuture},
	{Asset: banexg.AssetIndex, Kind: KindOption, Family: BarFamilyFuture},
	{Asset: banexg.AssetStock, Family: BarFamilyStock},
	{Asset: banexg.AssetETF, Family: BarFamilyStock},
	{Asset: banexg.AssetIndex, Family: BarFamilyStock},
	{Asset: banexg.AssetBond, Family: BarFamilyBond},
	{Asset: banexg.AssetFuture, Family: BarFamilyFuture},
	{Asset: banexg.AssetForex, Family: BarFamilyFX},
	{Asset: banexg.AssetCFD, Family: BarFamilyFX},
	{Asset: "", Family: BarFamilyCrypto},
}

var (
	barFamilyMap    = map[string]*BarFamily{}
	barFieldUnion   = map[string]*BarField{} // every family field by name (the first definition wins)
	fieldAdjRulesMu sync.RWMutex
	fieldAdjRules   = map[string]int{}
)

func init() {
	for _, fam := range barFamilies {
		fam.byName = make(map[string]*BarField, len(fam.Fields))
		fam.names = make([]string, 0, len(fam.Fields))
		for i := range fam.Fields {
			field := &fam.Fields[i]
			field.agg = barAggCodes[field.Agg]
			fam.byName[field.Name] = field
			fam.names = append(fam.names, field.Name)
			if i >= len(ohlcvBarFields) {
				fam.extra = append(fam.extra, field)
			}
			if strings.HasPrefix(field.Feed, barFeedLimitPrefix) {
				fam.limits = append(fam.limits, field)
			} else if field.Feed != "" {
				fam.settle = append(fam.settle, field)
			}
			if field.Kline == klineQuote && fam.quote == "" {
				fam.quote = field.Name
			}
			if _, ok := barFieldUnion[field.Name]; !ok {
				barFieldUnion[field.Name] = field
			}
		}
		barFamilyMap[fam.Name] = fam
	}
	barFamilyCrypto = barFamilyMap[BarFamilyCrypto]
}

// barFamilyCrypto is the family of crypto and of an instrument without an asset (barFamilyRules).
var barFamilyCrypto *BarFamily

// BarFamilies returns the table families in declaration order.
func BarFamilies() []*BarFamily {
	return append([]*BarFamily(nil), barFamilies...)
}

// BarFamilyByName returns the family called name, nil when there is none.
func BarFamilyByName(name string) *BarFamily {
	return barFamilyMap[name]
}

// BarFamilyFor returns the family of an asset mode (banexg Asset* and Instrument.Kind). Unknown assets fall back
// to the family of the empty asset.
func BarFamilyFor(asset, kind string) *BarFamily {
	// the first rule maps crypto to its family whatever the kind, and the empty asset falls back to it: the two
	// instruments of the hot per-bar path skip the rule scan
	if asset == banexg.AssetCrypto || asset == "" {
		return barFamilyCrypto
	}
	var fallback *BarFamily
	for _, r := range barFamilyRules {
		if r.Asset == "" {
			fallback = barFamilyMap[r.Family]
		}
		if r.Asset == asset && asset != "" && (r.Kind == "" || r.Kind == kind) {
			return barFamilyMap[r.Family]
		}
	}
	return fallback
}

// BarFamily returns the table family the instrument's bars are stored in (the default family for nil).
func (s *Instrument) BarFamily() *BarFamily {
	if s == nil {
		return BarFamilyFor("", "")
	}
	return BarFamilyFor(s.Asset, s.Kind)
}

// BarTable is the physical table of a family for a stored timeframe.
func BarTable(family, timeFrame string) string {
	return "bar_" + family + "_" + timeFrame
}

// Table is the physical table of the family for a stored timeframe.
func (f *BarFamily) Table(timeFrame string) string {
	return BarTable(f.Name, timeFrame)
}

// BarTable is the table the instrument's bars of a stored timeframe live in.
func (s *Instrument) BarTable(timeFrame string) string {
	return s.BarFamily().Table(timeFrame)
}

// IsBarTable reports whether table is a bar table of any family.
func IsBarTable(table string) bool {
	_, _, ok := ParseBarTable(table)
	return ok
}

// ParseBarTable splits a bar table name into its family and timeframe.
func ParseBarTable(table string) (*BarFamily, string, bool) {
	rest, ok := strings.CutPrefix(table, "bar_")
	if !ok {
		return nil, "", false
	}
	name, tf, ok := strings.Cut(rest, "_")
	if !ok || tf == "" {
		return nil, "", false
	}
	fam := barFamilyMap[name]
	if fam == nil {
		return nil, "", false
	}
	return fam, tf, true
}

// BarTables lists every bar table of the stored timeframe tf across the families.
func BarTables(timeFrame string) []string {
	out := make([]string, 0, len(barFamilies))
	for _, fam := range barFamilies {
		out = append(out, fam.Table(timeFrame))
	}
	return out
}

// FieldNames returns the stored columns of the family in declaration order.
func (f *BarFamily) FieldNames() []string {
	return append([]string(nil), f.names...)
}

// Field returns the family column called name.
func (f *BarFamily) Field(name string) (*BarField, bool) {
	field, ok := f.byName[name]
	return field, ok
}

// SeriesFields returns the family columns as series fields.
func (f *BarFamily) SeriesFields() []SeriesField {
	out := make([]SeriesField, len(f.Fields))
	for i, field := range f.Fields {
		out[i] = SeriesField{Name: field.Name, Type: field.Type}
	}
	return out
}

// SeriesInfo is the binding of the family for a stored timeframe: the kline source read and written through
// DataSeries.Values.
func (f *BarFamily) SeriesInfo(timeFrame string) *SeriesInfo {
	info := NewSeriesInfo(SeriesSourceKline, timeFrame, f.SeriesFields())
	info.Binding.Table = f.Table(timeFrame)
	return info
}

// Partition returns the physical layout of the family table of a stored timeframe.
func (f *BarFamily) Partition(timeFrame string) (BarPartition, error) {
	part, ok := f.Parts[timeFrame]
	if !ok {
		return BarPartition{}, fmt.Errorf("bar family %s has no table for timeframe %q", f.Name, timeFrame)
	}
	return part, nil
}

// KlineValues maps a banexg.Kline to the family's Values: every column fed by a Kline member is present, the
// others are absent (written as NULL, or zero for ZeroFill columns).
func (f *BarFamily) KlineValues(bar *banexg.Kline) map[string]any {
	values := make(map[string]any, len(f.Fields))
	for i := range f.Fields {
		field := &f.Fields[i]
		switch field.Kline {
		case klineOpen:
			values[field.Name] = bar.Open
		case klineHigh:
			values[field.Name] = bar.High
		case klineLow:
			values[field.Name] = bar.Low
		case klineClose:
			values[field.Name] = bar.Close
		case klineVolume:
			values[field.Name] = bar.Volume
		case klineQuote:
			values[field.Name] = bar.Quote
		case klineBuyVolume:
			values[field.Name] = bar.BuyVolume
		case klineTradeNum:
			values[field.Name] = bar.TradeNum
		}
	}
	return values
}

// quoteField is the column of the family fed by Kline.Quote ("" when it has none).
func (f *BarFamily) quoteField() string {
	return f.quote
}

// Kline is the inverse of KlineValues: the banexg.Kline carried by a row of the family. Members whose column is
// absent or NULL are zero; the OHLCV columns are required.
func (f *BarFamily) Kline(timeMS int64, values map[string]any) (banexg.Kline, error) {
	bar := banexg.Kline{Time: timeMS}
	for i := range f.Fields {
		field := &f.Fields[i]
		if field.Kline == "" {
			continue
		}
		if field.Kline == klineTradeNum {
			bar.TradeNum, _ = seriesIntValueDefault(values, field.Name)
			continue
		}
		var val float64
		if i < len(ohlcvBarFields) {
			var err error
			if val, err = seriesFloatValue(values, field.Name); err != nil {
				return bar, err
			}
		} else {
			val, _ = seriesFloatValueDefault(values, field.Name)
		}
		switch field.Kline {
		case klineOpen:
			bar.Open = val
		case klineHigh:
			bar.High = val
		case klineLow:
			bar.Low = val
		case klineClose:
			bar.Close = val
		case klineVolume:
			bar.Volume = val
		case klineQuote:
			bar.Quote = val
		case klineBuyVolume:
			bar.BuyVolume = val
		}
	}
	return bar, nil
}

// isBarKeyColumn reports the structural columns of every bar table (and the runtime end label).
func isBarKeyColumn(name string) bool {
	switch name {
	case "sid", "ts", "time", "end_ms":
		return true
	}
	return false
}

// Has reports whether name is a column of the family.
func (f *BarFamily) Has(name string) bool {
	_, ok := f.byName[name]
	return ok
}

// reserved reports whether field is a structural or family column, i.e. not an extension column of the family's
// tables.
func (f *BarFamily) reserved(field string) bool {
	if isBarKeyColumn(field) {
		return true
	}
	_, ok := f.byName[field]
	return ok
}

// ResolveFields is the projection read from the family's tables for a requested field list: an empty list is
// every family column. A requested name that is not a column of the family but is a Kline-fed column of the
// default family (the legacy field names consumers ask for by default) is replaced by the family column fed by
// the same Kline member, and dropped when the family has none; every other name is kept as an extension column.
func (f *BarFamily) ResolveFields(fields []string) []string {
	if len(fields) == 0 {
		return f.FieldNames()
	}
	def := BarFamilyFor("", "")
	seen := make(map[string]bool, len(fields))
	out := make([]string, 0, len(fields))
	for _, field := range fields {
		field = strings.TrimSpace(field)
		if field == "" {
			continue
		}
		if _, ok := f.byName[field]; !ok && f != def {
			if legacy, isLegacy := def.byName[field]; isLegacy && legacy.Kline != "" {
				field = ""
				for i := range f.Fields {
					if f.Fields[i].Kline == legacy.Kline {
						field = f.Fields[i].Name
						break
					}
				}
				if field == "" {
					continue
				}
			}
		}
		if seen[field] {
			continue
		}
		seen[field] = true
		out = append(out, field)
	}
	return out
}

// writeValue is the value stored for a column of a row: the row's value (nil is NULL) when the key is present;
// a missing ZeroFill column is written as zero and every other missing column as NULL.
func (f *BarFamily) writeValue(values map[string]any, field string) any {
	if value, ok := values[field]; ok {
		return value
	}
	if def, ok := f.byName[field]; ok && def.ZeroFill {
		if def.Type == "int" {
			return int64(0)
		}
		return float64(0)
	}
	return nil
}

// insertColumns is the column list of a bulk write: sid, the time column, the family columns, then the
// extension columns of the batch.
func (f *BarFamily) insertColumns(timeColumn string, extra []string) []string {
	cols := make([]string, 0, 2+len(f.names)+len(extra))
	cols = append(cols, "sid", timeColumn)
	cols = append(cols, f.names...)
	return append(cols, extra...)
}

// StoredBarTables lists every bar table: each family for each stored timeframe.
func StoredBarTables() []string {
	tfs := StoredKlineTimeframes()
	out := make([]string, 0, len(barFamilies)*len(tfs))
	for _, fam := range barFamilies {
		for _, tf := range tfs {
			out = append(out, fam.Table(tf))
		}
	}
	return out
}

// barFamilyOf returns the family of a stored instrument id through the query's catalog; an instrument the
// catalog does not know is stored in the default family.
func (q *Queries) barFamilyOf(sid int32) *BarFamily {
	return q.symbolByID(sid).BarFamily()
}

// barTable is the bar table of a stored instrument id for a stored timeframe (see barFamilyOf).
func (q *Queries) barTable(sid int32, timeFrame string) string {
	return q.barFamilyOf(sid).Table(timeFrame)
}

// groupSidsByFamily splits a sid set by bar family (cross-instrument operations run once per family table).
func (q *Queries) groupSidsByFamily(sids map[int32]bool) map[*BarFamily]map[int32]bool {
	out := make(map[*BarFamily]map[int32]bool)
	for sid, ok := range sids {
		if !ok {
			continue
		}
		fam := q.barFamilyOf(sid)
		if out[fam] == nil {
			out[fam] = make(map[int32]bool)
		}
		out[fam][sid] = true
	}
	return out
}

// barFieldAggRule is the default aggregation rule of a family column, by name across the families.
func barFieldAggRule(field string) (string, bool) {
	if def, ok := barFieldUnion[field]; ok {
		return def.Agg, true
	}
	return "", false
}

// RegisterFieldAdjRule declares how a series field (typically a user extension column) scales under price
// adjustment: AdjScalePrice, AdjScaleVolume or AdjScaleNone. Fields that are neither family columns nor
// registered are left unchanged.
func RegisterFieldAdjRule(field string, scale int) bool {
	field = strings.TrimSpace(field)
	if field == "" || scale < AdjScaleNone || scale > AdjScaleVolume {
		return false
	}
	fieldAdjRulesMu.Lock()
	fieldAdjRules[field] = scale
	fieldAdjRulesMu.Unlock()
	return true
}

// ScaleOfField returns the adjustment scaling class of a field: a registered rule wins, then the family column
// definition, else AdjScaleNone.
func ScaleOfField(field string) int {
	fieldAdjRulesMu.RLock()
	scale, ok := fieldAdjRules[field]
	fieldAdjRulesMu.RUnlock()
	if ok {
		return scale
	}
	if def, ok := barFieldUnion[field]; ok {
		return def.Adj
	}
	return AdjScaleNone
}

// resolveBarTable returns the family table a timeframe is read from: its own table for a stored timeframe,
// otherwise the table of the largest stored timeframe that divides it (subTF, with rate source bars per bar).
func resolveBarTable(fam *BarFamily, timeframe string) (table, subTF string, rate int) {
	if _, ok := aggMap[timeframe]; ok {
		return fam.Table(timeframe), "", 0
	}
	subTF, rate = getSubTf(timeframe)
	if subTF == "" {
		return "", "", 0
	}
	return fam.Table(subTF), subTF, rate
}
