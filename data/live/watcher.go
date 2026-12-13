package live

import (
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"

	"github.com/banbox/banbot/banio"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/data/spider"
	"github.com/banbox/banbot/marketstate"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	utils2 "github.com/banbox/banexg/utils"
	"go.uber.org/zap"
)

type SeriesWatcher struct {
	*banio.ClientIO
	Deps    *data.RuntimeDeps
	Symbols *catalog.Catalog
	jobs    map[string]map[int32]*WatchJob
	jobLock sync.RWMutex
	// idents is the spider identity (data venue id, venue market type) of every watched pair: the identity of
	// the market that serves its instrument. An instrument (sid) belongs to one market, so it has one identity.
	idents    map[int32][2]string
	initMsgs  []*banio.IOMsg
	initMu    sync.RWMutex
	OnDataMsg func(msg *spider.SeriesMsg) // 收到爬虫K线消息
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

// NewSeriesWatcher binds websocket callbacks and mutable
// market state to one runtime.
func NewSeriesWatcher(deps *data.RuntimeDeps, addr string) (*SeriesWatcher, *errs.Error) {
	if deps == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "series watcher requires explicit runtime dependencies")
	}
	if addr == "" {
		addr = deps.SpiderAddr()
	}
	symbols := deps.Symbols
	client, err := banio.NewClientIOWithState(deps.Core, addr, "", deps.Context())
	if err != nil {
		return nil, err
	}
	res := &SeriesWatcher{
		ClientIO: client,
		Deps:     deps,
		Symbols:  symbols,
		jobs:     make(map[string]map[int32]*WatchJob),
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
	go res.LoopPingContext(deps.Context(), 10)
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
		return w.Deps.Identity()
	}
	return "", ""
}

// insIdentity returns the spider identity of an instrument: the data venue of its market and that venue's
// market type.
func (w *SeriesWatcher) insIdentity(ins *orm.Instrument) (string, string) {
	if w == nil || w.Deps == nil {
		return "", ""
	}
	if ins == nil {
		return w.Deps.Identity()
	}
	return w.Deps.For(ins).Identity()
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
	if w.Symbols != nil {
		ins = w.Symbols.BySID(sid)
	}
	return w.insIdentity(ins)
}

// wireInstrument maps the (exchange, market, symbol) a spider message names to the instrument of this runtime:
// the symbol is read in the venue it was sent for (a symbol is unique inside one venue), and the message must
// carry the spider identity of that instrument's market. nil = not a pair of this runtime.
func (w *SeriesWatcher) wireInstrument(exgName, market, pair string) *orm.Instrument {
	if w == nil || w.Symbols == nil {
		return nil
	}
	return wireInstrument(w.Symbols, exgName, pair)
}

func wireInstrument(symbols *catalog.Catalog, exgName, pair string) *orm.Instrument {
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
	if w == nil || w.Deps == nil {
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
	return w.Deps.TimeMS()
}

func (w *SeriesWatcher) setPairMS(pair int32, barMS, waitMS int64) {
	if w != nil && w.Deps != nil {
		if state := w.Deps.PairCopiedState(); state != nil {
			state.SetPairMsAt(w.nowMS(), pair, barMS, waitMS)
		}
		return
	}
}

func (w *SeriesWatcher) delPairCopied(pair int32) {
	if w != nil && w.Deps != nil {
		if state := w.Deps.PairCopiedState(); state != nil {
			state.DelPairCopieds(pair)
		}
		return
	}
}

func (w *SeriesWatcher) setPrices(data []marketstate.PricePoint) {
	if w != nil && w.Deps != nil {
		if state := w.Deps.PriceState(); state != nil {
			state.SetPricesAt(w.nowMS(), data, "")
		}
		return
	}
}

func (w *SeriesWatcher) setPrice(pair *orm.Instrument, ask, bid float64) {
	if w != nil && w.Deps != nil {
		if state := w.Deps.PriceState(); state != nil {
			state.SetPriceAt(w.nowMS(), pair, ask, bid)
		}
		return
	}
}

func (w *SeriesWatcher) getOrderBook(pair int32) (*banexg.OrderBook, bool) {
	if w != nil && w.Deps != nil {
		if w.Deps.Core == nil {
			return nil, false
		}
		return w.Deps.Core.GetOdBook(pair)
	}
	return nil, false
}

func (w *SeriesWatcher) setOrderBook(pair int32, book *banexg.OrderBook) {
	if w != nil && w.Deps != nil {
		if w.Deps.IsolatedSubscriptions {
			return
		}
		if w.Deps.Core != nil {
			w.Deps.Core.SetOdBook(pair, book)
		}
		return
	}
}

func (w *SeriesWatcher) addTfPairHits(timeFrame string, pair int32, count int) {
	if w != nil && w.Deps != nil {
		if w.Deps.IsolatedSubscriptions {
			return
		}
		if w.Deps.Core != nil {
			w.Deps.Core.AddTfPairHits(timeFrame, pair, count)
		}
		return
	}
}

func (w *SeriesWatcher) beginCallback() bool {
	if w == nil || w.Deps == nil || w.Deps.Callbacks == nil {
		return true
	}
	return w.Deps.Callbacks.EnterCallback()
}

func (w *SeriesWatcher) endCallback() {
	if w == nil || w.Deps == nil || w.Deps.Callbacks == nil {
		return
	}
	w.Deps.Callbacks.LeaveCallback()
}

func (w *SeriesWatcher) getPrefix(exgName, marketType, jobType string) string {
	if jobType == "price" {
		// price不按品种订阅
		return fmt.Sprintf("%s_%s_%s", jobType, exgName, marketType)
	}
	return fmt.Sprintf("%s_%s_%s_", jobType, exgName, marketType)
}

func (w *SeriesWatcher) GetJob(msgType string, symbol int32) *WatchJob {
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

func (w *SeriesWatcher) GetJobs(msgType string) map[int32]*WatchJob {
	w.jobLock.RLock()
	pairMap, _ := w.jobs[msgType]
	var res map[int32]*WatchJob
	if len(pairMap) > 0 {
		res = maps.Clone(pairMap)
	}
	w.jobLock.RUnlock()
	return res
}

// job=nil means delete
func (w *SeriesWatcher) setJob(msgType string, symbol int32, job *WatchJob) {
	w.jobLock.Lock()
	pairMap, ok := w.jobs[msgType]
	if job != nil {
		if !ok {
			pairMap = make(map[int32]*WatchJob)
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
	if w.Symbols == nil {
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
			ins = w.Symbols.ResolveVenue(exgName, job.Symbol)
		} else if ins == nil {
			ins, _ = w.Symbols.Lookup(job.Symbol)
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
			exchange = w.Deps.For(group.resolved[0]).Venue()
		} else {
			exchange = w.Deps.Venue()
		}
		if exchange == nil {
			if len(group.resolved) > 0 && w.Deps.MarketSet().Len() > 1 {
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
		w.setJob(jobType, exs.ID, &WatchJob{Ins: exs, Symbol: j.Symbol, TimeFrame: j.TimeFrame, Since: j.Since})
		if j.Since > 0 {
			// 尽早启动延迟监听，避免spider始终未发送k线
			tfMSecs := int64(tfSecs * 1000)
			alignBarMs := exs.Calendar().Bind(tfMSecs).Align(w.nowMS())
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
	msg := &banio.IOMsg{Action: action, Data: data}
	err := w.WriteMsg(msg)
	if err != nil {
		return err
	}
	w.addInitMsg(msg)
	return nil
}

func (w *SeriesWatcher) addInitMsg(msg *banio.IOMsg) {
	w.initMu.Lock()
	w.initMsgs = append(w.initMsgs, msg)
	w.initMu.Unlock()
}

func (w *SeriesWatcher) initMsgsSnapshot() []*banio.IOMsg {
	w.initMu.RLock()
	msgs := slices.Clone(w.initMsgs)
	w.initMu.RUnlock()
	return msgs
}

// UnWatchJobs drops the subscriptions of pairs. Every pair is unsubscribed with the identity it was watched
// with (see WatchJobs); exgName/marketType, when given, name the identity the caller expects.
func (w *SeriesWatcher) UnWatchJobs(exgName, marketType, jobType string, pairs []int32) *errs.Error {
	if w.Deps != nil {
		if runtimeExg, runtimeMarket := w.identity(); (runtimeExg != "" && exgName != "" && exgName != runtimeExg) ||
			(runtimeMarket != "" && marketType != "" && marketType != runtimeMarket) {
			return errs.NewMsg(core.ErrBadConfig, "watch identity %s:%s does not match runtime %s:%s",
				exgName, marketType, runtimeExg, runtimeMarket)
		}
	}
	tags := make([]string, 0, len(pairs))
	for _, pair := range pairs {
		pairExg, pairMarket := exgName, marketType
		if w.Deps != nil {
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
	return w.WriteMsg(&banio.IOMsg{Action: "unsubscribe", Data: tags})
}

// sidSymbol is the symbol the spider knows an instrument by.
func (w *SeriesWatcher) sidSymbol(sid int32) string {
	if w != nil {
		return data.SidSymbol(w.Symbols, sid)
	}
	return ""
}

func (w *SeriesWatcher) onSpiderSeries(raw *banio.IOMsgRaw) {
	if raw == nil || !w.beginCallback() {
		return
	}
	defer w.endCallback()
	key := raw.Action
	payload := raw.Data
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
	var series spider.NotifySeries
	err_ := utils2.Unmarshal(payload, &series, utils2.JsonNumDefault)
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
	nextBarMS := job.Ins.Calendar().Bind(tfMSecs).Next(lastRowMS)
	w.setPairMS(sid, nextBarMS, tfMSecs)
	var msg = &spider.SeriesMsg{
		NotifySeries: series,
		Sid:          sid,
		Market:       data.MarketLabelOf(w.Symbols, ins),
		Stream:       msgType,
	}
	logFields := []zap.Field{zap.String("key", key), zap.Int("num", len(series.Rows)),
		zap.Int64("nextMS", nextBarMS)}
	if msgType == core.WsSubKLine {
		log.Debug("spider uohlcv", logFields...)
	} else {
		log.Debug("spider ohlcv", logFields...)
		// 记录收到的bar数量
		w.addTfPairHits(utils2.SecsToTF(series.TFSecs), sid, len(series.Rows))
	}
	// The watcher only routes: building the bars a consumer needs from the source bars is the live ingress
	// (live_ingress.go), behind the handler.
	w.OnDataMsg(msg)
}

func (w *SeriesWatcher) onPriceUpdate(raw *banio.IOMsgRaw) {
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
	points := make([]marketstate.PricePoint, 0, len(msg))
	for _, pair := range slices.Sorted(maps.Keys(msg)) {
		if ins := w.wireInstrument(exgName, market, pair); ins != nil {
			points = append(points, marketstate.PricePoint{Ins: ins, Price: msg[pair]})
		}
	}
	w.setPrices(points)
}

func (w *SeriesWatcher) onTrades(msg *banio.IOMsgRaw) {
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

func (w *SeriesWatcher) onBook(msg *banio.IOMsgRaw) {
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
