package orm

import (
	"fmt"
	"sort"
	"strings"

	"github.com/banbox/banbot/calendar"
	"github.com/banbox/banbot/stats"

	"github.com/banbox/banexg"
	utils2 "github.com/banbox/banexg/utils"
)

type SeriesField struct {
	Name string
	Type string
	Role string
}

const (
	SeriesSourceKline        = "kline"
	SeriesSourceDerived      = "derived"
	SeriesSourceMarkKline    = "mark_kline"
	SeriesSourceIndexKline   = "index_kline"
	SeriesSourcePremiumKline = "premium_kline"
	SeriesSourceFundingRate  = "funding_rate"
	SeriesSourceOpenInterest = "open_interest"
	DefaultPriceKlineTF      = "1m"
	DefaultFundingRateTF     = "8h"
	DefaultOpenInterestTF    = "5m"
)

const (
	FieldOpenInterest      = "oi"
	FieldOpenInterestValue = "oi_value"
	FieldTopLSPosRatio     = "top_ls_pos_ratio"
	FieldTopLSAccRatio     = "top_ls_acc_ratio"
	FieldGlobalLSRatio     = "global_ls_ratio"
	FieldTakerLSVolRatio   = "taker_ls_vol_ratio"
)

var openInterestDefaultFields = []string{
	FieldOpenInterest,
	FieldOpenInterestValue,
	FieldTopLSPosRatio,
	FieldTopLSAccRatio,
	FieldGlobalLSRatio,
	FieldTakerLSVolRatio,
}

var openInterestSupportedTFs = []string{
	"5m", "15m", "30m", "1h", "2h", "4h", "6h", "12h", "1d",
}

var priceKlineDefaultFields = []string{
	"open", "high", "low", "close",
}

var priceKlineSupportedTFs = []string{
	"1m", "3m", "5m", "15m", "30m", "1h", "2h", "4h", "6h", "8h", "12h", "1d", "3d", "1w", "1M",
}

func init() {
	RegisterAggRule("last", aggLast)
	for _, field := range openInterestDefaultFields {
		RegisterFieldAggRule(field, "last")
	}
}

var klineDefaultFields = []string{
	"open", "high", "low", "close", "volume", "quote", "buy_volume", "trade_num",
}

func DefaultKlineFields() []string {
	return append([]string(nil), klineDefaultFields...)
}

func DefaultFundingRateFields() []string {
	return []string{"rate"}
}

func DefaultOpenInterestFields() []string {
	return append([]string(nil), openInterestDefaultFields...)
}

func OpenInterestTimeFrames() []string {
	return append([]string(nil), openInterestSupportedTFs...)
}

func IsOpenInterestTimeFrame(timeFrame string) bool {
	tf := strings.TrimSpace(timeFrame)
	for _, item := range openInterestSupportedTFs {
		if item == tf {
			return true
		}
	}
	return false
}

func OpenInterestSeriesFields() []SeriesField {
	fields := make([]SeriesField, len(openInterestDefaultFields))
	for i, name := range openInterestDefaultFields {
		fields[i] = SeriesField{Name: name, Type: "float"}
	}
	return fields
}

func NewFundingRateSeriesInfo(timeFrame string) *SeriesInfo {
	tf := strings.TrimSpace(timeFrame)
	if tf == "" {
		tf = DefaultFundingRateTF
	}
	return NewSeriesInfo(SeriesSourceFundingRate, tf, []SeriesField{
		{Name: "rate", Type: "float"},
	})
}

func NewOpenInterestSeriesInfo(timeFrame string) *SeriesInfo {
	tf := strings.TrimSpace(timeFrame)
	if tf == "" {
		tf = DefaultOpenInterestTF
	}
	return NewSeriesInfo(SeriesSourceOpenInterest, tf, OpenInterestSeriesFields())
}

func DefaultPriceKlineFields() []string {
	return append([]string(nil), priceKlineDefaultFields...)
}

func PriceKlineSeriesFields() []SeriesField {
	fields := make([]SeriesField, len(priceKlineDefaultFields))
	for i, name := range priceKlineDefaultFields {
		fields[i] = SeriesField{Name: name, Type: "float"}
	}
	return fields
}

func PriceKlineTimeFrames() []string {
	return append([]string(nil), priceKlineSupportedTFs...)
}

func IsPriceKlineTimeFrame(timeFrame string) bool {
	tf := strings.TrimSpace(timeFrame)
	for _, item := range priceKlineSupportedTFs {
		if item == tf {
			return true
		}
	}
	return false
}

func IsPriceKlineSource(source string) bool {
	switch strings.TrimSpace(source) {
	case SeriesSourceMarkKline, SeriesSourceIndexKline, SeriesSourcePremiumKline:
		return true
	default:
		return false
	}
}

func IsOHLCSeriesSource(source string) bool {
	normalized := NormalizeSeriesSource(strings.TrimSpace(source))
	return normalized == SeriesSourceKline || IsPriceKlineSource(normalized)
}

func NewPriceKlineSeriesInfo(source, timeFrame string) *SeriesInfo {
	tf := strings.TrimSpace(timeFrame)
	if tf == "" {
		tf = DefaultPriceKlineTF
	}
	return NewSeriesInfo(strings.TrimSpace(source), tf, PriceKlineSeriesFields())
}

func NewMarkKlineSeriesInfo(timeFrame string) *SeriesInfo {
	return NewPriceKlineSeriesInfo(SeriesSourceMarkKline, timeFrame)
}

func NewIndexKlineSeriesInfo(timeFrame string) *SeriesInfo {
	return NewPriceKlineSeriesInfo(SeriesSourceIndexKline, timeFrame)
}

func NewPremiumKlineSeriesInfo(timeFrame string) *SeriesInfo {
	return NewPriceKlineSeriesInfo(SeriesSourcePremiumKline, timeFrame)
}

func NormalizeSeriesFields(source string, fields []string) []string {
	if len(fields) == 0 && NormalizeSeriesSource(source) == SeriesSourceKline {
		return DefaultKlineFields()
	}
	seen := make(map[string]bool, len(fields))
	out := make([]string, 0, len(fields))
	for _, field := range fields {
		field = strings.TrimSpace(field)
		if field == "" || seen[field] {
			continue
		}
		seen[field] = true
		out = append(out, field)
	}
	return out
}

func MergeSeriesFields(groups ...[]string) []string {
	seen := make(map[string]bool)
	var out []string
	for _, fields := range groups {
		for _, field := range fields {
			field = strings.TrimSpace(field)
			if field == "" || seen[field] {
				continue
			}
			seen[field] = true
			out = append(out, field)
		}
	}
	return out
}

type SeriesBinding struct {
	Table string
	// PerFamily marks a kline extension binding: Table is the bar table of the default family (the real
	// table the binding resolves to for an instrument of that family), and every operation resolves the
	// bar table of the target instrument's own family (bar_<family>_<tf>) instead.
	PerFamily  bool
	TimeColumn string
	EndColumn  string
	SIDColumn  string
	Fields     []SeriesField
}

type SeriesInfo struct {
	Name      string
	TimeFrame string
	Binding   SeriesBinding
}

func SeriesTableName(name, timeFrame string) string {
	if timeFrame == "" {
		return name
	}
	return fmt.Sprintf("%s_%s", name, timeFrame)
}

func NewSeriesInfo(name, timeFrame string, fields []SeriesField) *SeriesInfo {
	return &SeriesInfo{
		Name:      name,
		TimeFrame: timeFrame,
		Binding: SeriesBinding{
			Table:      SeriesTableName(name, timeFrame),
			TimeColumn: "ts",
			EndColumn:  "end_ms",
			SIDColumn:  "sid",
			Fields:     fields,
		},
	}
}

type DataRecord struct {
	Sid    int32
	TimeMS int64
	EndMS  int64
	Closed bool
	Values map[string]any
}

type DataSeries struct {
	Source    string
	Sid       int32
	TimeMS    int64
	EndMS     int64
	TimeFrame string
	Closed    bool
	IsWarmUp  bool
	Values    map[string]any
	Ins       *Instrument
	Adj       *AdjInfo
	// aggRows is the original input for an unfinished aggregate bucket. It is
	// deliberately private: it is runtime bookkeeping, not a user field, and
	// must never be serialized through Values.
	aggRows []*DataSeries
}

// HasNoAggRows reports that the private aggregation bookkeeping is empty, i.e.
// the series is fully described by its exported fields (as every cloned
// version-store record is).
func (s *DataSeries) HasNoAggRows() bool { return s.aggRows == nil }

func ResolveSeriesExSymbol(evt *DataSeries, extras ...*Instrument) *Instrument {
	return resolveSeriesExSymbol(nil, evt, extras...)
}

// ResolveSeriesExSymbolWithSymbolState resolves SID-only series against the
// supplied runtime catalog; a nil state resolves only from extras.
func ResolveSeriesExSymbolWithSymbolState(state SymbolSource, evt *DataSeries, extras ...*Instrument) *Instrument {
	return resolveSeriesExSymbol(state, evt, extras...)
}

func resolveSeriesExSymbol(state SymbolSource, evt *DataSeries, extras ...*Instrument) *Instrument {
	if evt == nil {
		return nil
	}
	if evt.Ins != nil {
		return evt.Ins
	}
	for _, exs := range extras {
		if exs != nil {
			return exs
		}
	}
	if evt.Sid > 0 && state != nil {
		return state.BySID(evt.Sid)
	}
	return nil
}

func (evt *DataSeries) CloneWithExSymbol(exs *Instrument) *DataSeries {
	if evt == nil {
		return nil
	}
	cp := *evt
	if exs == nil {
		exs = ResolveSeriesExSymbol(evt)
	}
	cp.Ins = exs
	if cp.Sid == 0 && exs != nil {
		cp.Sid = exs.ID
	}
	return &cp
}

func (evt *DataSeries) Symbol() string {
	exs := ResolveSeriesExSymbol(evt)
	if exs == nil {
		return ""
	}
	return exs.Symbol
}

func (evt *DataSeries) EnsureExSymbol(extras ...*Instrument) *Instrument {
	if evt == nil {
		return nil
	}
	exs := ResolveSeriesExSymbol(evt, extras...)
	if exs != nil {
		evt.Ins = exs
		if evt.Sid == 0 {
			evt.Sid = exs.ID
		}
	}
	return exs
}

func (evt *DataSeries) FloatValue(key string) (float64, error) {
	if evt == nil {
		return 0, fmt.Errorf("series event is nil")
	}
	return seriesFloatValue(evt.Values, key)
}

func (evt *DataSeries) FloatValueDefault(key string) (float64, bool) {
	if evt == nil {
		return 0, false
	}
	return seriesFloatValueDefault(evt.Values, key)
}

// FloatValueNonNull reads a numeric field with one map lookup. ok is false
// when the field is absent, NULL (nil) or not convertible to float64.
func (evt *DataSeries) FloatValueNonNull(key string) (float64, bool) {
	if evt == nil {
		return 0, false
	}
	val, found := evt.Values[key]
	if !found || val == nil {
		return 0, false
	}
	if num, isFloat := val.(float64); isFloat {
		return num, true
	}
	num, err := stats.ToFloat64(val)
	if err != nil {
		return 0, false
	}
	return num, true
}

func (evt *DataSeries) IntValueDefault(key string) (int64, bool) {
	if evt == nil {
		return 0, false
	}
	return seriesIntValueDefault(evt.Values, key)
}

func (evt *DataSeries) OpenValue() (float64, error) {
	return evt.FloatValue("open")
}

func (evt *DataSeries) HighValue() (float64, error) {
	return evt.FloatValue("high")
}

func (evt *DataSeries) LowValue() (float64, error) {
	return evt.FloatValue("low")
}

func (evt *DataSeries) CloseValue() (float64, error) {
	return evt.FloatValue("close")
}

func (evt *DataSeries) VolumeValue() (float64, error) {
	return evt.FloatValue("volume")
}

// QuoteValue is the turnover of the bar: the column of the instrument's bar family fed by Kline.Quote (quote
// for crypto, amount for stocks and futures), zero when it is absent, NULL or the family has none.
func (evt *DataSeries) QuoteValue() float64 {
	if evt == nil {
		return 0
	}
	field := evt.Ins.BarFamily().quote
	if field == "" {
		return 0
	}
	val, _ := evt.FloatValueDefault(field)
	return val
}

func (evt *DataSeries) BuyVolumeValue() float64 {
	val, _ := evt.FloatValueDefault("buy_volume")
	return val
}

func (evt *DataSeries) TradeNumValue() int64 {
	val, _ := evt.IntValueDefault("trade_num")
	return val
}

func (evt *DataSeries) HasOHLCV() bool {
	if evt == nil {
		return false
	}
	for _, key := range []string{"open", "high", "low", "close", "volume"} {
		if _, ok := evt.Values[key]; !ok {
			return false
		}
	}
	return true
}

func NormalizeSeriesSource(source string) string {
	if source == "" {
		return SeriesSourceKline
	}
	return source
}

// NewDataSeriesFromKline wraps a K-line labelled by its bar start; its Values are the columns of the
// instrument's bar family fed by the Kline (see BarFamily.KlineValues), the other family columns are absent. EndMS is the real end of the bar on the
// instrument's calendar (an explicit calendar may be passed for instruments no catalog published).
func NewDataSeriesFromKline(exs *Instrument, tf string, bar *banexg.Kline, adj *AdjInfo, isWarmUp, closed bool, cals ...*calendar.Calendar) *DataSeries {
	if bar == nil {
		return nil
	}
	sid := int32(0)
	if exs != nil {
		sid = exs.ID
	}
	cal := exs.Calendar()
	if len(cals) > 0 && cals[0] != nil {
		cal = cals[0]
	}
	return &DataSeries{
		Source:    SeriesSourceKline,
		Sid:       sid,
		TimeMS:    bar.Time,
		EndMS:     cal.Bind(int64(utils2.TFToSecs(tf)) * 1000).BarEnd(bar.Time),
		TimeFrame: tf,
		Closed:    closed,
		IsWarmUp:  isWarmUp,
		Values:    exs.BarFamily().KlineValues(bar),
		Ins:       exs,
		Adj:       adj,
	}
}

func NewDataSeriesFromInfoKline(bar *InfoKline) *DataSeries {
	if bar == nil || bar.PairTFKline == nil {
		return nil
	}
	var exs *Instrument
	if bar.Adj != nil {
		exs = bar.Adj.Instrument
	}
	evt := NewDataSeriesFromKline(exs, bar.TimeFrame, &bar.Kline, bar.Adj, bar.IsWarmUp, true)
	if evt != nil && evt.Sid == 0 {
		evt.Sid = bar.Sid
	}
	return evt
}

func KlineToDataSeries(bar *InfoKline) *DataSeries {
	return NewDataSeriesFromInfoKline(bar)
}

type seriesOHLCVFields struct {
	open      float64
	high      float64
	low       float64
	close     float64
	volume    float64
	quote     float64
	buyVolume float64
	tradeNum  int64
}

func (evt *DataSeries) readOHLCVFields() (seriesOHLCVFields, error) {
	if evt == nil {
		return seriesOHLCVFields{}, fmt.Errorf("series event is nil")
	}
	open, err := evt.OpenValue()
	if err != nil {
		return seriesOHLCVFields{}, err
	}
	high, err := evt.HighValue()
	if err != nil {
		return seriesOHLCVFields{}, err
	}
	low, err := evt.LowValue()
	if err != nil {
		return seriesOHLCVFields{}, err
	}
	closeVal, err := evt.CloseValue()
	if err != nil {
		return seriesOHLCVFields{}, err
	}
	volume, err := evt.VolumeValue()
	if err != nil {
		return seriesOHLCVFields{}, err
	}
	return seriesOHLCVFields{
		open:      open,
		high:      high,
		low:       low,
		close:     closeVal,
		volume:    volume,
		quote:     evt.QuoteValue(),
		buyVolume: evt.BuyVolumeValue(),
		tradeNum:  evt.TradeNumValue(),
	}, nil
}

func (evt *DataSeries) ResolveOHLCV(extras ...*Instrument) (*Instrument, seriesOHLCVFields, error) {
	if evt == nil {
		return nil, seriesOHLCVFields{}, fmt.Errorf("series event is nil")
	}
	exs := ResolveSeriesExSymbol(evt, extras...)
	if exs == nil {
		return nil, seriesOHLCVFields{}, fmt.Errorf("series event sid %d has no exsymbol", evt.Sid)
	}
	fields, err := evt.readOHLCVFields()
	if err != nil {
		return nil, seriesOHLCVFields{}, err
	}
	return exs, fields, nil
}

func (fields seriesOHLCVFields) KlineValue(timeMS int64) banexg.Kline {
	return banexg.Kline{
		Time:      timeMS,
		Open:      fields.open,
		High:      fields.high,
		Low:       fields.low,
		Close:     fields.close,
		Volume:    fields.volume,
		Quote:     fields.quote,
		BuyVolume: fields.buyVolume,
		TradeNum:  fields.tradeNum,
	}
}

func (evt *DataSeries) OHLCV(extras ...*Instrument) (*SeriesOHLCV, error) {
	exs, fields, err := evt.ResolveOHLCV(extras...)
	if err != nil {
		return nil, err
	}
	return &SeriesOHLCV{
		Sid:       exs.ID,
		Ins:       exs,
		Source:    evt.Source,
		Time:      evt.TimeMS,
		EndMS:     evt.EndMS,
		TimeFrame: evt.TimeFrame,
		Open:      fields.open,
		High:      fields.high,
		Low:       fields.low,
		Close:     fields.close,
		Volume:    fields.volume,
		Quote:     fields.quote,
		BuyVolume: fields.buyVolume,
		TradeNum:  fields.tradeNum,
		Adj:       evt.Adj,
		IsWarmUp:  evt.IsWarmUp,
		Closed:    evt.Closed,
	}, nil
}

func AsKline(evt *DataSeries, extras ...any) (*InfoKline, error) {
	var extraExs *Instrument
	for _, item := range extras {
		if val, ok := item.(*Instrument); ok && val != nil {
			extraExs = val
			break
		}
	}
	view, err := evt.OHLCV(extraExs)
	if err != nil {
		return nil, err
	}
	return view.ToInfoKline(), nil
}

func KlineToSeries(bar *InfoKline) *DataSeries {
	return KlineToDataSeries(bar)
}

// ResampleSeriesRecords aggregates records into bars of toTFMS on the calendar cal (nil: around the clock).
// shiftMS moves every record forward before bucketing (pre-fire).
func ResampleSeriesRecords(info *SeriesInfo, exs *Instrument, rows []*DataRecord, toTFMS, shiftMS int64, cal *calendar.Calendar) ([]*DataRecord, error) {
	if info == nil {
		return nil, fmt.Errorf("series info is required")
	}
	if toTFMS <= 0 {
		return nil, fmt.Errorf("target timeframe must be greater than zero")
	}
	if len(rows) == 0 {
		return nil, nil
	}
	b := newSeriesBucketer(info, exs, toTFMS, shiftMS, cal, false)
	for _, row := range rows {
		if row == nil {
			continue
		}
		if err := b.add(row, nil, row.TimeMS); err != nil {
			return nil, err
		}
	}
	if err := b.flush(); err != nil {
		return nil, err
	}
	return b.records, nil
}

// ResampleDataSeries aggregates rows of timeframe fromTFMS into bars of toTFMS. Bars are the buckets of cal
// (nil or calendar.FullDay: fixed-length epoch buckets): TimeMS is the bucket label and EndMS its real end. The
// second result tells whether the last returned bar is complete.
func ResampleDataSeries(exs *Instrument, tf string, rows, prev []*DataSeries, toTFMS int64, preFire float64, fromTFMS int64, cal *calendar.Calendar, isWarmUp bool) ([]*DataSeries, bool, error) {
	return ResampleDataSeriesWithSymbolState(nil, exs, tf, rows, prev, toTFMS, preFire, fromTFMS, cal, isWarmUp)
}

// ResampleDataSeriesWithSymbolState keeps SID-only rows on the supplied
// runtime symbol catalog.
func ResampleDataSeriesWithSymbolState(state SymbolSource, exs *Instrument, tf string,
	rows, prev []*DataSeries, toTFMS int64, preFire float64, fromTFMS int64, cal *calendar.Calendar, isWarmUp bool,
) ([]*DataSeries, bool, error) {
	if len(rows) == 0 {
		return nil, false, nil
	}
	if rows[0] == nil {
		return nil, false, fmt.Errorf("series event is nil")
	}
	if tf == "" {
		tf = utils2.SecsToTF(int(toTFMS / 1000))
	}
	source := NormalizeSeriesSource(rows[0].Source)
	if source == SeriesSourceKline {
		return resampleOHLCVSeries(state, exs, tf, rows, prev, toTFMS, preFire, fromTFMS, cal, isWarmUp)
	}
	info := NewSeriesInfo(source, tf, inferSeriesFields(prev, rows))
	result := make([]*DataSeries, 0, len(prev)+len(rows))
	// Completed previous buckets are already aggregated. Re-running arbitrary
	// user functions over their output is both incorrect and unnecessarily
	// expensive, so carry them through unchanged (apart from warm-up state).
	if len(prev) > 1 {
		for _, row := range prev[:len(prev)-1] {
			if row == nil {
				continue
			}
			cp := *row
			cp.IsWarmUp = isWarmUp
			cp.aggRows = nil
			result = append(result, &cp)
		}
	}
	var active []*DataSeries
	if len(prev) > 0 && prev[len(prev)-1] != nil {
		active = aggregationRows(prev[len(prev)-1])
	}
	active = append(active, rows...)
	shiftMS := int64(float64(toTFMS) * preFire)
	aggRecords, sources, err := resampleSeriesWithSources(info, exs, active, toTFMS, shiftMS, cal)
	if err != nil {
		return nil, false, err
	}
	for i, record := range aggRecords {
		row := RecordToSeries(info, exs, record)
		if row == nil {
			continue
		}
		row.IsWarmUp = isWarmUp
		if i < len(sources) {
			row.aggRows = append([]*DataSeries(nil), sources[i]...)
		}
		result = append(result, row)
	}
	lastFinished := false
	if fromTFMS > 0 && len(result) > 0 {
		lastFinished = cal.Bind(toTFMS).SlotDone(cal.Bind(fromTFMS), shiftMS, rows[len(rows)-1].TimeMS, result[len(result)-1].TimeMS)
	}
	for i, row := range result {
		if i < len(result)-1 || lastFinished {
			row.aggRows = nil
		}
	}
	return result, lastFinished, nil
}

// aggregationRows returns the original rows represented by an aggregate
// output. A raw input has no sidecar and therefore represents itself.
func aggregationRows(row *DataSeries) []*DataSeries {
	if row == nil {
		return nil
	}
	if len(row.aggRows) == 0 {
		return []*DataSeries{row}
	}
	return append([]*DataSeries(nil), row.aggRows...)
}

// resampleSeriesWithSources performs one aggregation pass and retains the
// source rows for each output bucket so an unfinished bucket can be resumed
// without treating its prior aggregate as a raw input.
func resampleSeriesWithSources(info *SeriesInfo, exs *Instrument, rows []*DataSeries,
	toTFMS, shiftMS int64, cal *calendar.Calendar) ([]*DataRecord, [][]*DataSeries, error) {
	if len(rows) == 0 {
		return nil, nil, nil
	}
	b := newSeriesBucketer(info, exs, toTFMS, shiftMS, cal, true)
	for _, row := range rows {
		if row == nil {
			return nil, nil, fmt.Errorf("series event is nil")
		}
		record := SeriesToRecord(row)
		if record == nil {
			continue
		}
		if err := b.add(record, row, row.TimeMS); err != nil {
			return nil, nil, err
		}
	}
	if err := b.flush(); err != nil {
		return nil, nil, err
	}
	return b.records, b.sources, nil
}

// seriesBucketer aggregates time-ordered records into the buckets of a calendar grid with the series' per-field
// aggregation rules. With keepSources it also retains, per output bucket, the DataSeries rows the bucket came from.
type seriesBucketer struct {
	info                  *SeriesInfo
	exs                   *Instrument
	fields                []SeriesField
	grid                  calendar.Grid
	shiftMS               int64
	keepSources           bool
	records               []*DataRecord
	sources               [][]*DataSeries
	bucket                []*DataRecord
	bucketSources         []*DataSeries
	bucketTime, bucketEnd int64
}

func newSeriesBucketer(info *SeriesInfo, exs *Instrument, toTFMS, shiftMS int64, cal *calendar.Calendar, keepSources bool) *seriesBucketer {
	return &seriesBucketer{info: info, exs: exs, fields: NormalizedSeriesBinding(info.Binding).Fields,
		grid: cal.Bind(toTFMS), shiftMS: shiftMS, keepSources: keepSources}
}

// add puts record (with its source row, when sources are kept) into the bucket of timeMS, closing the open
// bucket first when timeMS starts a new one.
func (b *seriesBucketer) add(record *DataRecord, src *DataSeries, timeMS int64) error {
	timeAlign, timeEnd := b.grid.Slot(b.shiftMS, timeMS)
	if len(b.bucket) > 0 && timeAlign != b.bucketTime {
		if err := b.flush(); err != nil {
			return err
		}
	}
	if len(b.bucket) == 0 {
		b.bucketTime, b.bucketEnd = timeAlign, timeEnd
	}
	b.bucket = append(b.bucket, record)
	if b.keepSources {
		b.bucketSources = append(b.bucketSources, src)
	}
	return nil
}

// flush aggregates the open bucket into one record.
func (b *seriesBucketer) flush() error {
	if len(b.bucket) == 0 {
		return nil
	}
	values := make(map[string]any, len(b.fields))
	for _, field := range b.fields {
		fn, ok := GetAggRuleFunc(seriesAggRule(b.info, b.exs, field.Name))
		if !ok {
			fn, _ = GetAggRuleFunc("last")
		}
		val, err := fn(b.bucket, field)
		if err != nil {
			return err
		}
		values[field.Name] = val
	}
	b.records = append(b.records, &DataRecord{
		Sid:    b.bucket[0].Sid,
		TimeMS: b.bucketTime,
		EndMS:  b.bucketEnd,
		Closed: b.bucket[len(b.bucket)-1].Closed,
		Values: values,
	})
	if b.keepSources {
		b.sources = append(b.sources, append([]*DataSeries(nil), b.bucketSources...))
	}
	b.bucket, b.bucketSources = nil, nil
	return nil
}

func inferSeriesFields(groups ...[]*DataSeries) []SeriesField {
	seen := make(map[string]any)
	for _, rows := range groups {
		for _, row := range rows {
			if row == nil {
				continue
			}
			for key, val := range row.Values {
				existing, ok := seen[key]
				if !ok || (existing == nil && val != nil) {
					seen[key] = val
				}
			}
		}
	}
	keys := make([]string, 0, len(seen))
	for key := range seen {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	fields := make([]SeriesField, 0, len(keys))
	for _, key := range keys {
		fields = append(fields, SeriesField{Name: key, Type: inferSeriesFieldType(seen[key])})
	}
	return fields
}

func inferSeriesFieldType(val any) string {
	switch val.(type) {
	case bool:
		return "bool"
	case string:
		return "string"
	case int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64:
		return "int"
	case float32, float64:
		return "float"
	default:
		return "json"
	}
}

func seriesAggRule(info *SeriesInfo, exs *Instrument, field string) string {
	if exs != nil {
		if rule, ok := exs.AggRuleMap()[field]; ok {
			return rule
		}
	}
	if rule, ok := GetFieldAggRule(field); ok {
		return rule
	}
	if info != nil && IsOHLCSeriesSource(info.Name) {
		// The bar family data: the column of the instrument's own family first, then any family's column.
		if def, ok := exs.BarFamily().byName[field]; ok {
			return def.Agg
		}
		if rule, ok := barFieldAggRule(field); ok {
			return rule
		}
	}
	return "last"
}

func seriesFloatValue(values map[string]any, key string) (float64, error) {
	if values == nil {
		return 0, fmt.Errorf("series event missing field %q", key)
	}
	val, ok := values[key]
	if !ok {
		return 0, fmt.Errorf("series event missing field %q", key)
	}
	if num, ok := val.(float64); ok {
		return num, nil
	}
	return stats.ToFloat64(val)
}

func seriesFloatValueDefault(values map[string]any, key string) (float64, bool) {
	if values == nil {
		return 0, false
	}
	val, ok := values[key]
	if !ok {
		return 0, false
	}
	if num, ok := val.(float64); ok {
		return num, true
	}
	num, err := stats.ToFloat64(val)
	if err != nil {
		return 0, false
	}
	return num, true
}

func seriesIntValueDefault(values map[string]any, key string) (int64, bool) {
	if values == nil {
		return 0, false
	}
	val, ok := values[key]
	if !ok {
		return 0, false
	}
	if num, ok := val.(int64); ok {
		return num, true
	}
	num, err := stats.ToInt64(val)
	if err != nil {
		return 0, false
	}
	return num, true
}
