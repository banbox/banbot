package data

import (
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"

	"github.com/banbox/banbot/com"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/utils"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	utils2 "github.com/banbox/banexg/utils"
	"go.uber.org/zap"
)

type SeriesWatcher struct {
	*utils.ClientIO
	deps    *RuntimeDeps
	symbols *orm.Catalog
	jobs    map[string]map[int32]*PairTFCache
	jobLock sync.RWMutex
	// idents is the spider identity (data venue id, venue market type) of every watched pair: the identity of
	// the market that serves its instrument. An instrument (sid) belongs to one market, so it has one identity.
	idents    map[int32][2]string
	initMsgs  []*utils.IOMsg
	initMu    sync.RWMutex
	OnDataMsg func(msg *SeriesMsg) // 收到爬虫K线消息
	OnTrades  func(ins *orm.Instrument, trades []*banexg.Trade)
	OnDepth   func(ins *orm.Instrument, dep *banexg.OrderBook)
}

// WatchJob subscribes one instrument. Ins names it (its market gives the spider identity); Symbol, the
// symbol the spider is sent, defaults to Ins.Symbol.
type WatchJob struct {
	Ins       *orm.Instrument
	Symbol    string
	TimeFrame string
	Since     int64
}

func (j *PairTFCache) getFinishes(rows []*orm.DataSeries, lastFinish bool) []*orm.DataSeries {
	if len(rows) == 0 {
		return rows
	}
	j.WaitBar = nil
	if !lastFinish {
		j.WaitBar = rows[len(rows)-1]
		rows = rows[:len(rows)-1]
	}
	return rows
}

// NewSeriesWatcherWithRuntimeDeps binds websocket callbacks and mutable
// market state to one runtime.
func NewSeriesWatcherWithRuntimeDeps(deps *RuntimeDeps, addr string) (*SeriesWatcher, *errs.Error) {
	if deps == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "series watcher requires explicit runtime dependencies")
	}
	if addr == "" {
		addr = deps.spiderAddr()
	}
	symbols := deps.Symbols
	client, err := utils.NewClientIOWithState(deps.Core, addr, "", deps.context())
	if err != nil {
		return nil, err
	}
	res := &SeriesWatcher{
		ClientIO: client,
		deps:     deps,
		symbols:  symbols,
		jobs:     make(map[string]map[int32]*PairTFCache),
	}
	res.Listens[core.WsSubKLine] = res.onSpiderSeries
	res.Listens["ohlcv"] = res.onSpiderSeries
	res.Listens["price"] = res.onPriceUpdate
	res.Listens[core.WsSubTrade] = res.onTrades
	res.Listens[core.WsSubDepth] = res.onBook
	res.ReInitConn = func() {
		msgs := res.initMsgsSnapshot()
		if len(msgs) == 0 {
			return
		}
		for _, msg := range msgs {
			if writeErr := res.WriteMsg(msg); writeErr != nil {
				msgText, _ := utils2.MarshalString(msg)
				log.Error("re init conn fail", zap.String("msg", msgText))
				return
			}
		}
	}
	go res.LoopPingContext(deps.context(), 10)
	return res, nil
}

// RunForever delegates socket lifecycle ownership to BanConn.
func (w *SeriesWatcher) RunForever() *errs.Error {
	if w == nil || w.ClientIO == nil {
		return nil
	}
	return w.ClientIO.RunForever()
}

// Stop delegates the non-blocking stop phase to BanConn. Call Join after it.
func (w *SeriesWatcher) Stop() *errs.Error {
	if w == nil || w.ClientIO == nil {
		return nil
	}
	return w.ClientIO.Stop()
}

func (w *SeriesWatcher) Close() *errs.Error {
	return w.Stop()
}

func (w *SeriesWatcher) Join() {
	if w == nil || w.ClientIO == nil {
		return
	}
	w.ClientIO.Join()
}

// identity is the identity of a runtime with ONE data venue ("" with several markets: the identity is then per
// pair, see pairIdentity).
func (w *SeriesWatcher) identity() (string, string) {
	if w != nil {
		return w.deps.identity()
	}
	return "", ""
}

// insIdentity returns the spider identity of an instrument: the data venue of its market and that venue's
// market type.
func (w *SeriesWatcher) insIdentity(ins *orm.Instrument) (string, string) {
	if w == nil || w.deps == nil {
		return "", ""
	}
	if ins == nil {
		return w.deps.identity()
	}
	return w.deps.For(ins).identity()
}

// pairIdentity returns the spider identity of a pair: the one it was watched with, else the identity of the
// market that serves the instrument of that symbol (the runtime's only identity when it has one market).
func (w *SeriesWatcher) pairIdentity(sid int32) (string, string) {
	if w == nil {
		return "", ""
	}
	if exgName, market, ok := w.watchedIdentity(sid); ok {
		return exgName, market
	}
	if exgName, market := w.identity(); exgName != "" {
		return exgName, market
	}
	var ins *orm.Instrument
	if w.symbols != nil {
		ins = w.symbols.BySID(sid)
	}
	return w.insIdentity(ins)
}

// wireInstrument maps the (exchange, market, symbol) a spider message names to the instrument of this runtime:
// the symbol is read in the venue it was sent for (a symbol is unique inside one venue), and the message must
// carry the spider identity of that instrument's market. nil = not a pair of this runtime.
func (w *SeriesWatcher) wireInstrument(exgName, market, pair string) *orm.Instrument {
	if w == nil || w.symbols == nil {
		return nil
	}
	return wireInstrument(w.symbols, exgName, pair)
}

func wireInstrument(symbols *orm.Catalog, exgName, pair string) *orm.Instrument {
	if symbols == nil {
		return nil
	}
	if exgName != "" {
		if ins := symbols.ResolveVenue(exgName, pair); ins != nil {
			return ins
		}
	}
	ins, _ := symbols.Lookup(pair)
	return ins
}

// watchedIdentity returns the identity a pair was watched with (WatchJobs).
func (w *SeriesWatcher) watchedIdentity(sid int32) (string, string, bool) {
	w.jobLock.RLock()
	id, ok := w.idents[sid]
	w.jobLock.RUnlock()
	return id[0], id[1], ok
}

// acceptsPair reports whether a spider message of (exgName, market) is for the pair as this runtime watches it.
// A watcher without runtime dependencies checks nothing.
func (w *SeriesWatcher) acceptsPair(exgName, market string, sid int32) bool {
	if w == nil || w.deps == nil {
		return true
	}
	wantExg, wantMarket := w.pairIdentity(sid)
	return exgName == wantExg && market == wantMarket
}

// watchesIdentity reports whether (exgName, market) is an identity this runtime watches: the identity of one of
// its watched pairs, or the runtime's only identity.
func (w *SeriesWatcher) watchesIdentity(exgName, market string) bool {
	if runtimeExg, runtimeMarket := w.identity(); runtimeExg != "" || runtimeMarket != "" {
		return exgName == runtimeExg && market == runtimeMarket
	}
	w.jobLock.RLock()
	defer w.jobLock.RUnlock()
	for _, id := range w.idents {
		if id[0] == exgName && id[1] == market {
			return true
		}
	}
	return false
}

func (w *SeriesWatcher) setPairIdentity(pair int32, exgName, market string) {
	w.jobLock.Lock()
	if w.idents == nil {
		w.idents = make(map[int32][2]string)
	}
	w.idents[pair] = [2]string{exgName, market}
	w.jobLock.Unlock()
}

func (w *SeriesWatcher) nowMS() int64 {
	if w == nil {
		return 0
	}
	return w.deps.timeMS()
}

func (w *SeriesWatcher) setPairMS(pair int32, barMS, waitMS int64) {
	if w != nil && w.deps != nil {
		if state := w.deps.pairCopiedState(); state != nil {
			state.SetPairMsAt(w.nowMS(), pair, barMS, waitMS)
		}
		return
	}
}

func (w *SeriesWatcher) delPairCopied(pair int32) {
	if w != nil && w.deps != nil {
		if state := w.deps.pairCopiedState(); state != nil {
			state.DelPairCopieds(pair)
		}
		return
	}
}

func (w *SeriesWatcher) setPrices(data []com.PricePoint) {
	if w != nil && w.deps != nil {
		if state := w.deps.priceState(); state != nil {
			state.SetPricesAt(w.nowMS(), data, "")
		}
		return
	}
}

func (w *SeriesWatcher) setPrice(pair *orm.Instrument, ask, bid float64) {
	if w != nil && w.deps != nil {
		if state := w.deps.priceState(); state != nil {
			state.SetPriceAt(w.nowMS(), pair, ask, bid)
		}
		return
	}
}

func (w *SeriesWatcher) getOrderBook(pair int32) (*banexg.OrderBook, bool) {
	if w != nil && w.deps != nil {
		if w.deps.Core == nil {
			return nil, false
		}
		return w.deps.Core.GetOdBook(pair)
	}
	return nil, false
}

func (w *SeriesWatcher) setOrderBook(pair int32, book *banexg.OrderBook) {
	if w != nil && w.deps != nil {
		if w.deps.IsolatedSubscriptions {
			return
		}
		if w.deps.Core != nil {
			w.deps.Core.SetOdBook(pair, book)
		}
		return
	}
}

func (w *SeriesWatcher) addTfPairHits(timeFrame string, pair int32, count int) {
	if w != nil && w.deps != nil {
		if w.deps.IsolatedSubscriptions {
			return
		}
		if w.deps.Core != nil {
			w.deps.Core.AddTfPairHits(timeFrame, pair, count)
		}
		return
	}
}

func (w *SeriesWatcher) beginCallback() bool {
	if w == nil || w.deps == nil || w.deps.Callbacks == nil {
		return true
	}
	return w.deps.Callbacks.EnterCallback()
}

func (w *SeriesWatcher) endCallback() {
	if w == nil || w.deps == nil || w.deps.Callbacks == nil {
		return
	}
	w.deps.Callbacks.LeaveCallback()
}

func (w *SeriesWatcher) getPrefix(exgName, marketType, jobType string) string {
	if jobType == "price" {
		// price不按品种订阅
		return fmt.Sprintf("%s_%s_%s", jobType, exgName, marketType)
	}
	return fmt.Sprintf("%s_%s_%s_", jobType, exgName, marketType)
}

func (w *SeriesWatcher) GetJob(msgType string, symbol int32) *PairTFCache {
	w.jobLock.RLock()
	pairMap, ok := w.jobs[msgType]
	if ok {
		job, _ := pairMap[symbol]
		w.jobLock.RUnlock()
		return job
	}
	w.jobLock.RUnlock()
	return nil
}

func (w *SeriesWatcher) GetJobs(msgType string) map[int32]*PairTFCache {
	w.jobLock.RLock()
	pairMap, _ := w.jobs[msgType]
	var res map[int32]*PairTFCache
	if len(pairMap) > 0 {
		res = maps.Clone(pairMap)
	}
	w.jobLock.RUnlock()
	return res
}

// job=nil means delete
func (w *SeriesWatcher) setJob(msgType string, symbol int32, job *PairTFCache) {
	w.jobLock.Lock()
	pairMap, ok := w.jobs[msgType]
	if job != nil {
		if !ok {
			pairMap = make(map[int32]*PairTFCache)
			w.jobs[msgType] = pairMap
		}
		pairMap[symbol] = job
	} else if len(pairMap) > 0 {
		delete(pairMap, symbol)
	}
	w.jobLock.Unlock()
}

/*
WatchJobs
Subscribe data from crawlers. Every job is subscribed with the identity (data venue, venue market type) of the
market that serves its instrument, so one runtime can watch several markets. exgName/marketType, when given,
name the identity the caller expects: a job of another identity is rejected. Empty = per job.
从爬虫订阅数据。ohlcv/uohlcv/trade/depth
*/
func (w *SeriesWatcher) WatchJobs(exgName, marketType, jobType string, jobs ...WatchJob) *errs.Error {
	if runtimeExg, runtimeMarket := w.identity(); (runtimeExg != "" && exgName != "" && exgName != runtimeExg) ||
		(runtimeMarket != "" && marketType != "" && marketType != runtimeMarket) {
		return errs.NewMsg(core.ErrBadConfig, "watch identity %s:%s does not match runtime %s:%s",
			exgName, marketType, runtimeExg, runtimeMarket)
	}
	if w.symbols == nil {
		return errs.NewMsg(core.ErrInvalidSymbol, "runtime symbol state is required")
	}
	// Resolve and validate every job before anything is saved or sent.
	type watchGroup struct {
		exgName, market string
		jobs            []WatchJob
		resolved        []*orm.Instrument
	}
	var groups []*watchGroup
	for _, job := range jobs {
		ins := job.Ins
		if ins == nil && exgName != "" {
			ins = w.symbols.ResolveVenue(exgName, job.Symbol)
		} else if ins == nil {
			ins, _ = w.symbols.Lookup(job.Symbol)
		}
		if job.Symbol == "" && ins != nil {
			job.Symbol = ins.Symbol
		}
		if ins == nil {
			return errs.NewMsg(core.ErrInvalidSymbol, "%s:%s:%s not found in runtime symbol state",
				exgName, marketType, job.Symbol)
		}
		jobExg, jobMarket := w.insIdentity(ins)
		if (jobExg != "" && exgName != "" && exgName != jobExg) || (jobMarket != "" && marketType != "" && marketType != jobMarket) {
			return errs.NewMsg(core.ErrBadConfig, "watch identity %s:%s does not match %s:%s of the market of %s",
				exgName, marketType, jobExg, jobMarket, job.Symbol)
		}
		if jobExg == "" {
			jobExg = exgName
		}
		if jobMarket == "" {
			jobMarket = marketType
		}
		var group *watchGroup
		for _, item := range groups {
			if item.exgName == jobExg && item.market == jobMarket {
				group = item
			}
		}
		if group == nil {
			group = &watchGroup{exgName: jobExg, market: jobMarket}
			groups = append(groups, group)
		}
		group.jobs = append(group.jobs, job)
		group.resolved = append(group.resolved, ins)
	}
	if len(jobs) == 0 {
		// a subscription without pairs (price) is per identity
		groups = append(groups, &watchGroup{exgName: exgName, market: marketType})
		if exgName == "" && marketType == "" {
			groups[0].exgName, groups[0].market = w.identity()
		}
	}
	for _, group := range groups {
		var exchange banexg.BanExchange
		if len(group.resolved) > 0 {
			exchange = w.deps.For(group.resolved[0]).exchange()
		} else {
			exchange = w.deps.exchange()
		}
		if exchange == nil {
			if len(group.resolved) > 0 && w.deps.markets().Len() > 1 {
				return errs.NewMsg(core.ErrInvalidSymbol, "%s belongs to no market of the runtime: live data needs a market for it in `markets`", group.resolved[0].Symbol)
			}
			return errs.NewMsg(core.ErrBadConfig, "runtime exchange is required")
		}
	}
	for _, group := range groups {
		if err := w.watchGroup(group.exgName, group.market, jobType, group.jobs, group.resolved); err != nil {
			return err
		}
	}
	return nil
}

func (w *SeriesWatcher) watchGroup(exgName, marketType, jobType string, jobs []WatchJob, resolved []*orm.Instrument) *errs.Error {
	prefix := w.getPrefix(exgName, marketType, jobType)
	tags := make([]string, 0, len(jobs))
	pairs := make([]string, 0, len(jobs))
	minTfSecs := 300
	for i, j := range jobs {
		exs := resolved[i]
		w.setPairIdentity(exs.ID, exgName, marketType)
		job := w.GetJob(jobType, exs.ID)
		if job != nil {
			continue
		}
		tfSecs := utils2.TFToSecs(j.TimeFrame)
		minTfSecs = min(minTfSecs, tfSecs)
		if strings.HasSuffix(prefix, "_") {
			tags = append(tags, prefix+j.Symbol)
		}
		pairs = append(pairs, j.Symbol)
		w.setJob(jobType, exs.ID, &PairTFCache{TimeFrame: j.TimeFrame, TFSecs: tfSecs, exSymbol: exs, SubNextMS: j.Since})
		if j.Since > 0 {
			// 尽早启动延迟监听，避免spider始终未发送k线
			tfMSecs := int64(tfSecs * 1000)
			alignBarMs := exs.Calendar().Align(tfMSecs, w.nowMS())
			w.setPairMS(exs.ID, alignBarMs, tfMSecs)
		}
	}
	if !strings.HasSuffix(prefix, "_") {
		tags = append(tags, prefix)
	}
	err := w.SendMsg("subscribe", tags)
	if err != nil {
		return err
	}
	if minTfSecs < 60 && banexg.IsContract(marketType) && jobType == "ohlcv" {
		//The contract market does not support OHLCV below 1M, and WS is used to listen to transaction aggregation
		//合约市场不支持1m以下的ohlcv，使用ws监听交易归集
		jobType = core.WsSubTrade
	}
	args := append([]string{exgName, marketType, jobType}, pairs...)
	return w.SendMsg("watch_pairs", args)
}

func (w *SeriesWatcher) SendMsg(action string, data interface{}) *errs.Error {
	msg := &utils.IOMsg{Action: action, Data: data}
	err := w.WriteMsg(msg)
	if err != nil {
		return err
	}
	w.addInitMsg(msg)
	return nil
}

func (w *SeriesWatcher) addInitMsg(msg *utils.IOMsg) {
	w.initMu.Lock()
	w.initMsgs = append(w.initMsgs, msg)
	w.initMu.Unlock()
}

func (w *SeriesWatcher) initMsgsSnapshot() []*utils.IOMsg {
	w.initMu.RLock()
	msgs := slices.Clone(w.initMsgs)
	w.initMu.RUnlock()
	return msgs
}

// UnWatchJobs drops the subscriptions of pairs. Every pair is unsubscribed with the identity it was watched
// with (see WatchJobs); exgName/marketType, when given, name the identity the caller expects.
func (w *SeriesWatcher) UnWatchJobs(exgName, marketType, jobType string, pairs []int32) *errs.Error {
	if w.deps != nil {
		if runtimeExg, runtimeMarket := w.identity(); (runtimeExg != "" && exgName != "" && exgName != runtimeExg) ||
			(runtimeMarket != "" && marketType != "" && marketType != runtimeMarket) {
			return errs.NewMsg(core.ErrBadConfig, "watch identity %s:%s does not match runtime %s:%s",
				exgName, marketType, runtimeExg, runtimeMarket)
		}
	}
	tags := make([]string, 0, len(pairs))
	for _, pair := range pairs {
		pairExg, pairMarket := exgName, marketType
		if w.deps != nil {
			wantExg, wantMarket := w.pairIdentity(pair)
			if (wantExg != "" && exgName != "" && exgName != wantExg) || (wantMarket != "" && marketType != "" && marketType != wantMarket) {
				return errs.NewMsg(core.ErrBadConfig, "watch identity %s:%s does not match %s:%s of the market of %s",
					exgName, marketType, wantExg, wantMarket, w.sidSymbol(pair))
			}
			if pairExg == "" {
				pairExg = wantExg
			}
			if pairMarket == "" {
				pairMarket = wantMarket
			}
		}
		prefix := w.getPrefix(pairExg, pairMarket, jobType)
		if strings.HasSuffix(prefix, "_") {
			tags = append(tags, prefix+w.sidSymbol(pair))
		}
	}
	for _, pair := range pairs {
		w.setJob(jobType, pair, nil)
		w.delPairCopied(pair)
	}
	if len(tags) == 0 {
		return nil
	}
	return w.WriteMsg(&utils.IOMsg{Action: "unsubscribe", Data: tags})
}

// sidSymbol is the symbol the spider knows an instrument by.
func (w *SeriesWatcher) sidSymbol(sid int32) string {
	if w != nil {
		return sidSymbol(w.symbols, sid)
	}
	return ""
}

func (w *SeriesWatcher) onSpiderSeries(raw *utils.IOMsgRaw) {
	if raw == nil || !w.beginCallback() {
		return
	}
	defer w.endCallback()
	key := raw.Action
	data := raw.Data
	if w.OnDataMsg == nil {
		log.Debug("spider series skipped", zap.String("key", key))
		return
	}
	parts := strings.Split(key, "_")
	if len(parts) < 4 {
		log.Debug("spider series invalid key", zap.String("key", key))
		return
	}
	msgType, exgName, market, pair := parts[0], parts[1], parts[2], strings.Join(parts[3:], "_")
	ins := w.wireInstrument(exgName, market, pair)
	if ins == nil || !w.acceptsPair(exgName, market, ins.ID) {
		return
	}
	sid := ins.ID
	job := w.GetJob(msgType, sid)
	if job == nil {
		// 未监听，忽略
		log.Debug("spider series ignored", zap.String("key", key))
		return
	}
	var series NotifySeries
	err_ := utils2.Unmarshal(data, &series, utils2.JsonNumDefault)
	if err_ != nil {
		log.Debug("onSpiderSeries spider series decode fail", zap.String("key", key))
		return
	}
	if len(series.Rows) == 0 {
		log.Debug("spider series empty", zap.String("key", key))
		return
	}
	// 更新收到的时间戳
	lastRowMS := series.Rows[len(series.Rows)-1].TimeMS
	tfMSecs := int64(series.TFSecs * 1000)
	// The label of the next bar the instrument's calendar expects (the next open across a break or a close).
	nextBarMS := job.exSymbol.Calendar().NextBar(tfMSecs, lastRowMS)
	w.setPairMS(sid, nextBarMS, tfMSecs)
	var msg = &SeriesMsg{
		NotifySeries: series,
		Sid:          sid,
		Market:       marketLabelOf(w.symbols, ins),
	}
	logFields := []zap.Field{zap.String("key", key), zap.Int("num", len(series.Rows)),
		zap.Int64("nextMS", nextBarMS)}
	if msgType == core.WsSubKLine {
		log.Debug("spider uohlcv", logFields...)
		w.OnDataMsg(msg)
		return
	}
	log.Debug("spider ohlcv", logFields...)
	// 记录收到的bar数量
	timeFrame := utils2.SecsToTF(series.TFSecs)
	w.addTfPairHits(timeFrame, sid, len(series.Rows))
	// 检测并填充缺失的K线
	olds, err := job.fillLacksWithRuntimeDeps(w.deps, job.exSymbol, series.TFSecs, series.Rows[0].TimeMS, nextBarMS)
	if err != nil {
		log.Error("fillLacks fail", zap.String("pair", pair), zap.Error(err))
		return
	}
	// 归集更新指定的周期
	var finishes []*orm.DataSeries
	if series.TFSecs < job.TFSecs {
		//和旧的bar_row合并更新，判断是否有完成的bar
		curRows := series.Rows
		if job.WaitBar != nil {
			olds = append(olds, job.WaitBar)
		}
		jobMSecs := int64(job.TFSecs * 1000)
		var aggRows []*orm.DataSeries
		var lastDone bool
		aggRows, lastDone, err = buildAggSeriesWithRuntimeDeps(w.deps, job.exSymbol, utils2.SecsToTF(job.TFSecs),
			curRows, jobMSecs, 0, olds, tfMSecs, false)
		if err != nil {
			log.Error("build series fail", zap.String("pair", pair), zap.Error(err))
			return
		}
		finishes = job.getFinishes(aggRows, lastDone)
	} else {
		finishes = series.Rows
	}
	if len(finishes) > 0 {
		msg.TFSecs = job.TFSecs
		msg.Interval = job.TFSecs
		msg.Rows = finishes
		w.OnDataMsg(msg)
	}
}

func (w *SeriesWatcher) onPriceUpdate(raw *utils.IOMsgRaw) {
	if raw == nil || !w.beginCallback() {
		return
	}
	defer w.endCallback()
	key, data := raw.Action, raw.Data
	parts := strings.Split(key, "_")
	if len(parts) < 3 {
		return
	}
	exgName, market := parts[1], parts[2]
	if !w.watchesIdentity(exgName, market) {
		return
	}
	var msg map[string]float64
	err := utils2.Unmarshal(data, &msg, utils2.JsonNumDefault)
	if err != nil {
		log.Warn("onPriceUpdate receive invalid msg", zap.String("raw", string(data)), zap.Error(err))
		return
	}
	// the symbols of one price message belong to the venue it was sent for
	points := make([]com.PricePoint, 0, len(msg))
	for _, pair := range slices.Sorted(maps.Keys(msg)) {
		if ins := w.wireInstrument(exgName, market, pair); ins != nil {
			points = append(points, com.PricePoint{Ins: ins, Price: msg[pair]})
		}
	}
	w.setPrices(points)
}

func (w *SeriesWatcher) onTrades(msg *utils.IOMsgRaw) {
	if msg == nil || !w.beginCallback() {
		return
	}
	defer w.endCallback()
	if w.OnTrades == nil {
		return
	}
	key, data := msg.Action, msg.Data
	parts := strings.Split(key, "_")
	if len(parts) < 4 {
		return
	}
	exgName, market, pair := parts[1], parts[2], strings.Join(parts[3:], "_")
	ins := w.wireInstrument(exgName, market, pair)
	if ins == nil || !w.acceptsPair(exgName, market, ins.ID) {
		return
	}
	var trades []*banexg.Trade
	err := utils2.Unmarshal(data, &trades, utils2.JsonNumDefault)
	if err != nil {
		log.Error("onTrades receive invalid data", zap.String("raw", string(data)),
			zap.Error(err))
		return
	}
	if len(trades) == 0 {
		return
	}
	last := trades[len(trades)-1]
	if _, ok := w.getOrderBook(ins.ID); !ok {
		w.setPrice(ins, last.Price, last.Price)
	}
	w.OnTrades(ins, trades)
}

func (w *SeriesWatcher) onBook(msg *utils.IOMsgRaw) {
	if msg == nil || !w.beginCallback() {
		return
	}
	defer w.endCallback()
	key, data := msg.Action, msg.Data
	parts := strings.Split(key, "_")
	if len(parts) < 4 {
		return
	}
	msgType, exgName, market, pair := parts[0], parts[1], parts[2], strings.Join(parts[3:], "_")
	ins := w.wireInstrument(exgName, market, pair)
	if ins == nil {
		return
	}
	if wantExg, wantMarket := w.pairIdentity(ins.ID); exgName != wantExg || market != wantMarket {
		return
	}
	job := w.GetJob(msgType, ins.ID)
	if job == nil {
		// 未监听，忽略
		return
	}
	var book banexg.OrderBook
	err := utils2.Unmarshal(data, &book, utils2.JsonNumDefault)
	if err != nil {
		log.Error("onBook receive invalid data", zap.String("raw", string(data)),
			zap.Error(err))
		return
	}
	if book.Symbol == "" {
		return
	}
	if len(book.Asks.Price) == 0 || len(book.Bids.Price) == 0 {
		return
	}
	w.setPrice(ins, book.Asks.Price[0], book.Bids.Price[0])
	w.setOrderBook(ins.ID, &book)
	if w.OnDepth != nil {
		w.OnDepth(ins, &book)
	}
}
