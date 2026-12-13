package strat

import (
	"fmt"
	"maps"
	"math"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/stats"
	utils2 "github.com/banbox/banexg/utils"
	ta "github.com/banbox/banta"
)

const DefaultDataHubCache = 1500

var klineBarEnvFields = [...]string{
	"open", "high", "low", "close", "volume", "quote", "buy_volume", "trade_num",
}

type DataHub struct {
	mu            sync.RWMutex
	sourceMap     map[string]map[string]map[int32]*DataFields // timeframe:source:sid
	curMS         int64
	limit         int
	explicitLimit bool
}

type DataFields struct {
	mu                    sync.RWMutex
	seriesMap             map[string]*ta.Series
	rawMap                map[string]any // values from the latest event; map presence preserves explicit NULL
	DoneMS                int64
	TimeMS                int64
	Source                string
	Sid                   int32
	Symbol                string
	TimeFrame             string
	Closed                bool
	IsWarmUp              bool
	env                   *ta.BarEnv
	isKlineEnv            bool
	klineFieldsRegistered bool
	seriesFields          map[string]bool
	seriesNames           []string
	seriesList            []*ta.Series // seriesMap values in seriesNames order; rebuilt when the names change
	seriesNameSet         map[string]struct{}
	autoSeries            bool
	configured            bool
	limit                 int
	explicitLimit         bool
	// pit marks the view of a point-in-time reference subscription (see FinView): it changes when a report is
	// published, not per bar, so AllReady does not wait for it.
	pit bool
	// calRef is the calendar handle of the stream's instrument (nil = trades around the clock): it decides
	// at which times a bar of the stream's timeframe closes.
	calRef atomic.Pointer[orm.CalRef]
}

func NewDataHub(limit ...int) *DataHub {
	curLimit := DefaultDataHubCache
	explicit := false
	if len(limit) > 0 && limit[0] > 0 {
		curLimit = limit[0]
		explicit = true
	}
	return &DataHub{
		sourceMap:     make(map[string]map[string]map[int32]*DataFields),
		limit:         curLimit,
		explicitLimit: explicit,
	}
}

func (d *DataHub) MaxCache() int {
	if d == nil {
		return 0
	}
	d.mu.RLock()
	limit := d.limit
	d.mu.RUnlock()
	return limit
}

// SetMaxCache overrides the maximum retained history length for this DataHub
// and every non-explicitly-sized DataFields view it owns.
func (d *DataHub) SetMaxCache(limit int) {
	if d == nil || limit <= 0 {
		return
	}
	d.mu.Lock()
	d.limit = limit
	d.explicitLimit = true
	var list []*DataFields
	for _, bySource := range d.sourceMap {
		for _, bySID := range bySource {
			for _, fields := range bySID {
				if fields != nil {
					list = append(list, fields)
				}
			}
		}
	}
	d.mu.Unlock()
	for _, fields := range list {
		fields.setHubLimit(limit)
	}
}

func (d *DataHub) raiseMinCache(limit int) {
	if d == nil || limit <= 0 {
		return
	}
	d.mu.Lock()
	if d.explicitLimit || limit <= d.limit {
		d.mu.Unlock()
		return
	}
	d.limit = limit
	var list []*DataFields
	for _, bySource := range d.sourceMap {
		for _, bySID := range bySource {
			for _, fields := range bySID {
				if fields != nil {
					list = append(list, fields)
				}
			}
		}
	}
	d.mu.Unlock()
	for _, fields := range list {
		fields.raiseMinCache(limit)
	}
}

// Configure pre-registers subscriptions so AllReady also accounts for data
// streams that have not emitted their first value yet.
func (d *DataHub) Configure(subs []*DataSub) {
	if d == nil {
		return
	}
	d.mu.Lock()
	explicitHub := d.explicitLimit
	type pending struct {
		fields *DataFields
		sub    *DataSub
	}
	items := make([]pending, 0, len(subs))
	for _, sub := range subs {
		if sub == nil || sub.Hidden || sub.Ins == nil || sub.TimeFrame == "" {
			continue
		}
		fields := d.ensureLocked(sub.TimeFrame, sub.Source, sub.Ins.ID)
		items = append(items, pending{fields: fields, sub: sub})
	}
	d.mu.Unlock()
	for _, item := range items {
		item.fields.configureSub(item.sub, !explicitHub)
	}
}

func (d *DataHub) findKlineBySymbol(tf string, symbols ...string) *DataFields {
	if d == nil || tf == "" || len(symbols) == 0 {
		return nil
	}
	d.mu.RLock()
	bySource := d.sourceMap[tf]
	bySID := bySource[orm.SeriesSourceKline]
	var candidates []*DataFields
	for _, fields := range bySID {
		if fields != nil {
			candidates = append(candidates, fields)
		}
	}
	d.mu.RUnlock()
	for _, sym := range symbols {
		if sym == "" {
			continue
		}
		for _, fields := range candidates {
			if fields.symbolName() == sym {
				return fields
			}
		}
	}
	return nil
}

func (d *DataHub) Get(tf string, source string, sid int32) *DataFields {
	if d == nil {
		return nil
	}
	source = orm.NormalizeSeriesSource(source)
	d.mu.RLock()
	bySource := d.sourceMap[tf]
	bySID := bySource[source]
	fields := bySID[sid]
	d.mu.RUnlock()
	return fields
}

// ResetSid clears the history of every view of one instrument's stream (all timeframes), keeping the views and
// their field configuration. The data layer calls it before it replays the warm-up of an instrument whose price
// adjustment changed, so the replayed bars rebuild the series instead of being dropped as already seen.
func (d *DataHub) ResetSid(source string, sid int32) {
	if d == nil {
		return
	}
	source = orm.NormalizeSeriesSource(source)
	var list []*DataFields
	d.mu.RLock()
	for _, bySource := range d.sourceMap {
		if fields := bySource[source][sid]; fields != nil {
			list = append(list, fields)
		}
	}
	d.mu.RUnlock()
	for _, fields := range list {
		fields.reset()
	}
}

func (d *DataFields) reset() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.DoneMS, d.TimeMS = 0, 0
	clear(d.rawMap)
	clear(d.seriesMap)
	d.seriesList = nil
	d.env = nil
}

// Set updates one subscribed stream and returns the processed field view.
// seriesFields is optional; omitting it enables the default float-field policy.
func (d *DataHub) Set(evt *orm.DataSeries, seriesFields ...[]string) *DataFields {
	if d == nil || evt == nil {
		return nil
	}
	endMS := dataEndMS(evt)
	d.mu.Lock()
	fields := d.ensureLocked(evt.TimeFrame, evt.Source, evt.Sid)
	if len(seriesFields) > 0 {
		fields.configure(seriesFields[0])
	} else {
		fields.configureDefault()
	}
	if endMS > d.curMS {
		d.curMS = endMS
	}
	d.mu.Unlock()
	fields.update(evt, endMS)
	return fields
}

// AllReady reports whether every stream whose timeframe closes at the current
// event time has been updated through that time. Longer, not-yet-closing
// timeframes do not block the result.
func (d *DataHub) AllReady() bool {
	if d == nil {
		return false
	}
	d.mu.RLock()
	defer d.mu.RUnlock()
	if d.curMS <= 0 || len(d.sourceMap) == 0 {
		return false
	}
	for tf, bySource := range d.sourceMap {
		// Whether a bar of tf closes now is a property of each instrument's calendar: the epoch grid around
		// the clock (computed once per timeframe), the session ends otherwise.
		epochCloses := timeFrameClosesAt(tf, d.curMS)
		tfMS := int64(0)
		for _, bySID := range bySource {
			for _, fields := range bySID {
				if fields == nil {
					return false
				}
				if fields.pit {
					continue
				}
				closes := epochCloses
				if cal := fields.calRef.Load().Cal(); !cal.Full() {
					if tfMS == 0 {
						tfMS = int64(utils2.TFToSecs(tf)) * 1000
					}
					closes = tfMS <= 0 || cal.Bind(tfMS).ClosesAt(d.curMS)
				}
				if closes && fields.DoneMS < d.curMS {
					return false
				}
			}
		}
	}
	return true
}

func (d *DataHub) ensureLocked(tf, source string, sid int32) *DataFields {
	source = orm.NormalizeSeriesSource(source)
	bySource := d.sourceMap[tf]
	if bySource == nil {
		bySource = make(map[string]map[int32]*DataFields)
		d.sourceMap[tf] = bySource
	}
	bySID := bySource[source]
	if bySID == nil {
		bySID = make(map[int32]*DataFields)
		bySource[source] = bySID
	}
	fields := bySID[sid]
	if fields == nil {
		fields = &DataFields{
			seriesMap:    make(map[string]*ta.Series),
			rawMap:       make(map[string]any),
			seriesFields: make(map[string]bool),
			limit:        d.limit,
		}
		bySID[sid] = fields
	}
	return fields
}

func (d *DataFields) configureSub(sub *DataSub, raiseWarmup bool) {
	if sub == nil {
		return
	}
	d.mu.Lock()
	if sub.Ins != nil && sub.Ins.Symbol != "" && d.Symbol == "" {
		d.Symbol = sub.Ins.Symbol
	}
	if ref := sub.Ins.CalendarRef(); ref != nil {
		d.calRef.Store(ref)
	}
	if orm.NormalizeSeriesSource(sub.Source) == orm.SeriesSourceKline {
		d.isKlineEnv = true
	}
	if raiseWarmup && !d.explicitLimit && sub.WarmupNum > 0 {
		if target := sub.WarmupNum + 100; target > d.limit {
			d.limit = target
			if d.env != nil {
				d.env.MaxCache = target
			}
		}
	}
	d.configureLocked(sub.SeriesFields)
	d.mu.Unlock()
}

func (d *DataFields) configure(names []string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.configureLocked(names)
}

func (d *DataFields) configureLocked(names []string) {
	d.configured = true
	if len(names) == 0 {
		d.autoSeries = true
		return
	}
	changed := false
	for _, name := range names {
		if name == "" {
			continue
		}
		d.seriesFields[name] = true
		changed = d.addSeriesNameLocked(name) || changed
	}
	if changed {
		sort.Strings(d.seriesNames)
		d.seriesList = nil
	}
}

func (d *DataFields) configureDefault() {
	d.mu.Lock()
	if !d.configured {
		d.configured = true
		d.autoSeries = true
	}
	d.mu.Unlock()
}

func (d *DataFields) MaxCache() int {
	if d == nil {
		return 0
	}
	d.mu.RLock()
	limit := d.limit
	d.mu.RUnlock()
	return limit
}

// SetMaxCache overrides the maximum retained history length for this stream's
// Series and underlying BarEnv.
func (d *DataFields) SetMaxCache(limit int) {
	if d == nil || limit <= 0 {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	d.limit = limit
	d.explicitLimit = true
	if d.env != nil {
		d.env.MaxCache = limit
	}
	for _, s := range d.seriesMap {
		if s != nil {
			s.Cut(limit)
		}
	}
}

func (d *DataFields) setHubLimit(limit int) {
	if d == nil || limit <= 0 {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.explicitLimit {
		return
	}
	d.limit = limit
	if d.env != nil {
		d.env.MaxCache = limit
	}
	for _, s := range d.seriesMap {
		if s != nil {
			s.Cut(limit)
		}
	}
}

func (d *DataFields) raiseMinCache(limit int) {
	if d == nil || limit <= 0 {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.explicitLimit || limit <= d.limit {
		return
	}
	d.limit = limit
	if d.env != nil {
		d.env.MaxCache = limit
	}
}

func (d *DataFields) symbolName() string {
	if d == nil {
		return ""
	}
	d.mu.RLock()
	sym := d.Symbol
	d.mu.RUnlock()
	return sym
}

// BarEnv returns the synchronized K-line *ta.BarEnv for K-line or OHLCV streams
// once at least one bar has arrived, or nil when not yet ready or non-OHLCV.
func (d *DataFields) BarEnv() *ta.BarEnv {
	if d == nil {
		return nil
	}
	d.mu.RLock()
	defer d.mu.RUnlock()
	if !d.isKlineEnv || d.env == nil || d.env.Close == nil {
		return nil
	}
	return d.env
}

func (d *DataFields) update(evt *orm.DataSeries, endMS int64) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.DoneMS > 0 && endMS <= d.DoneMS {
		return
	}
	d.TimeMS = evt.TimeMS
	d.DoneMS = endMS
	d.Source = orm.NormalizeSeriesSource(evt.Source)
	d.Sid = evt.Sid
	if evt.Ins != nil && evt.Ins.Symbol != "" {
		d.Symbol = evt.Ins.Symbol
	}
	if ref := evt.Ins.CalendarRef(); ref != nil && d.calRef.Load() != ref {
		d.calRef.Store(ref)
	}
	d.TimeFrame = evt.TimeFrame
	d.Closed = evt.Closed
	d.IsWarmUp = evt.IsWarmUp
	clear(d.rawMap)

	if !d.isKlineEnv && (d.Source == orm.SeriesSourceKline || evt.HasOHLCV()) {
		d.isKlineEnv = true
	}
	changed := false
	if d.isKlineEnv && !d.klineFieldsRegistered {
		for _, name := range klineBarEnvFields {
			changed = d.addSeriesNameLocked(name) || changed
		}
		d.klineFieldsRegistered = true
	}
	for name, value := range evt.Values {
		d.rawMap[name] = value
		if d.autoSeries {
			if _, selected := d.seriesNameSet[name]; !selected && isFloatValue(value) {
				changed = d.addSeriesNameLocked(name) || changed
			}
		}
	}
	if changed {
		sort.Strings(d.seriesNames)
		d.seriesList = nil
	}
	if len(d.seriesNames) == 0 {
		return
	}
	if d.env == nil {
		// a data series has no market of its own: the environment is unlabeled
		exgName, market, symName := "", "", fmt.Sprintf("%s:%d", d.Source, evt.Sid)
		if evt.Ins != nil {
			exgName = evt.Ins.Scope
			if evt.Ins.Symbol != "" {
				symName = evt.Ins.Symbol
			}
		} else if d.Symbol != "" {
			symName = d.Symbol
		}
		d.env, _ = ta.NewBarEnv(exgName, market, symName, evt.TimeFrame)
		if d.env == nil {
			d.env = &ta.BarEnv{
				Exchange:   exgName,
				MarketType: market,
				Symbol:     symName,
				TimeFrame:  evt.TimeFrame,
				MaxCache:   d.limit,
				Items:      make(map[int]*ta.Series),
			}
		}
		if d.limit > 0 {
			d.env.MaxCache = d.limit
		}
		if evt.Sid > 0 {
			d.env.Data.Store("sid", int64(evt.Sid))
		}
	}
	d.env.TimeStart = evt.TimeMS
	d.env.TimeStop = endMS
	d.env.BarNum++
	if len(d.seriesList) != len(d.seriesNames) {
		d.seriesList = make([]*ta.Series, len(d.seriesNames))
		for i, name := range d.seriesNames {
			d.seriesList[i] = d.seriesMap[name]
		}
	}
	for i, name := range d.seriesNames {
		value := math.NaN()
		if raw, ok := evt.Values[name]; ok && raw != nil {
			if num, err := stats.ToFloat64(raw); err == nil {
				value = num
			}
		}
		series := d.seriesList[i]
		if series == nil {
			series = d.env.NewSeries([]float64{value})
			series.Time = endMS
			d.seriesMap[name] = series
			d.seriesList[i] = series
		} else {
			if series.Time >= series.Env.TimeStop {
				series.Append(value) // repeated bar: Append reports it
			}
			// Same effect as series.Append(value) for a float64, without boxing it.
			series.Time = series.Env.TimeStop
			series.Data = append(series.Data, value)
			if d.limit > 0 {
				series.Cut(d.limit)
			}
		}
	}
	if d.isKlineEnv && d.env.Open == nil {
		d.env.Open = d.seriesMap["open"]
		d.env.High = d.seriesMap["high"]
		d.env.Low = d.seriesMap["low"]
		d.env.Close = d.seriesMap["close"]
		d.env.Volume = d.seriesMap["volume"]
		d.env.Quote = d.seriesMap["quote"]
		d.env.BuyVolume = d.seriesMap["buy_volume"]
		d.env.TradeNum = d.seriesMap["trade_num"]
	}
}

func (d *DataFields) addSeriesNameLocked(name string) bool {
	if _, exists := d.seriesNameSet[name]; exists {
		return false
	}
	if d.seriesNameSet == nil {
		d.seriesNameSet = make(map[string]struct{}, len(d.seriesFields)+len(d.seriesMap)+1)
	}
	d.seriesNameSet[name] = struct{}{}
	d.seriesNames = append(d.seriesNames, name)
	return true
}

func (d *DataFields) Series(name string) *ta.Series {
	if d == nil {
		return nil
	}
	d.mu.RLock()
	series := d.seriesMap[name]
	d.mu.RUnlock()
	return series
}

func (d *DataFields) Float64(name string) float64 {
	value := d.Raw(name)
	result, _ := stats.ToFloat64(value)
	return result
}

func (d *DataFields) Int64(name string) int64 {
	value := d.Raw(name)
	switch num := value.(type) {
	case int:
		return int64(num)
	case int8:
		return int64(num)
	case int16:
		return int64(num)
	case int32:
		return int64(num)
	case int64:
		return num
	case uint:
		return int64(num)
	case uint8:
		return int64(num)
	case uint16:
		return int64(num)
	case uint32:
		return int64(num)
	case uint64:
		return int64(num)
	}
	result, _ := stats.ToFloat64(value)
	if math.IsNaN(result) || math.IsInf(result, 0) {
		return 0
	}
	return int64(result)
}

func (d *DataFields) String(name string) string {
	value := d.Raw(name)
	if value == nil {
		return ""
	}
	if text, ok := value.(string); ok {
		return text
	}
	return fmt.Sprint(value)
}

func (d *DataFields) Raw(name string) any {
	value, _ := d.RawValue(name)
	return value
}

// RawValue returns the value from the latest event and whether that field was
// present in the event. The boolean distinguishes an explicit nil from a
// missing field; series(name) remains the derived numeric history.
func (d *DataFields) RawValue(name string) (any, bool) {
	if d == nil {
		return nil, false
	}
	d.mu.RLock()
	defer d.mu.RUnlock()
	value, ok := d.rawMap[name]
	return value, ok
}

// RawValues returns a shallow copy of the latest event's field map. Explicit
// NULL fields stay present with a nil value; arbitrary field types are kept.
func (d *DataFields) RawValues() map[string]any {
	if d == nil {
		return nil
	}
	d.mu.RLock()
	defer d.mu.RUnlock()
	return maps.Clone(d.rawMap)
}

// Has reports whether the latest event contained name, including when its
// value was explicitly nil.
func (d *DataFields) Has(name string) bool {
	_, ok := d.RawValue(name)
	return ok
}

func (s *StratJob) defaultDataHubLimit() int {
	limit := DefaultDataHubCache
	if s != nil {
		if s.rtCore() != nil && s.rtCore().NumTaCache() > limit {
			limit = s.rtCore().NumTaCache()
		}
		if s.Strat != nil && s.Strat.WarmupNum > 0 {
			limit = max(limit, s.Strat.WarmupNum+100)
		}
	}
	return limit
}

func newJobDataHub(job *StratJob) *DataHub {
	hub := NewDataHub()
	hub.raiseMinCache(job.defaultDataHubLimit())
	return hub
}

// SetData feeds one event into the job's data hub and returns the updated field view. Everything that depends
// on configuration (the hub's cache floor, the subscriptions, the fundamentals binding, the flags) is settled
// once by bindData on the first event; the steady state is the hub update plus the fin advance.
func (e JobEngine) SetData(evt *orm.DataSeries) *DataFields {
	s := e.job
	if s == nil || evt == nil {
		return nil
	}
	if s.flags.Load()&jobFlagBound == 0 || s.DataHub == nil {
		s.bindData(evt)
	}
	fields := s.DataHub.Set(evt)
	if s.fin != finNone {
		s.advanceFin(dataEndMS(evt), evt.IsWarmUp)
	}
	return fields
}

// bindData configures the job's data hub from its subscriptions and publishes the job flags. evt is the first
// event, used as the time the fundamentals views are bound at.
func (s *StratJob) bindData(evt *orm.DataSeries) {
	if s.DataHub == nil {
		s.DataHub = NewDataHub()
	}
	s.DataHub.raiseMinCache(s.defaultDataHubLimit())
	if s.flags.Load()&jobFlagBound != 0 {
		return // the hub was replaced after binding: it only needed its cache floor
	}
	var fin []*DataSub
	subs := collectDataSubs(s.rtSymbols(), s, &fin)
	if s.fin == nil && s.inspect == nil {
		s.bindFinSubs(fin, dataEndMS(evt))
	}
	if s.Ins != nil && s.TimeFrame != "" {
		subs = append(subs, &DataSub{
			Source: orm.SeriesSourceKline, Ins: s.Ins, TimeFrame: s.TimeFrame,
		})
	}
	s.DataHub.Configure(subs)
	flags := jobFlagBound
	if s.Strat != nil && s.Strat.OnEvent != nil {
		flags |= jobFlagEvents
	}
	s.flags.Store(flags)
}

func dataEndMS(evt *orm.DataSeries) int64 {
	if evt.EndMS > 0 {
		return evt.EndMS
	}
	secs, err := utils2.TFToSecSafe(evt.TimeFrame)
	if err != nil || secs <= 0 {
		return evt.TimeMS
	}
	// The end of the bar on the instrument's calendar (TimeMS + timeframe around the clock).
	return evt.Ins.Calendar().Bind(int64(secs) * 1000).BarEnd(evt.TimeMS)
}

func timeFrameClosesAt(tf string, curMS int64) bool {
	secs, err := utils2.TFToSecSafe(tf)
	if err != nil || secs <= 0 {
		return true
	}
	tfMS := int64(secs) * 1000
	_, offsetSecs := utils2.GetTfAlignOrigin(secs)
	delta := curMS - int64(offsetSecs)*1000
	return delta%tfMS == 0
}

func isFloatValue(value any) bool {
	switch value.(type) {
	case float32, float64:
		return true
	default:
		return false
	}
}
