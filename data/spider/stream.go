package spider

import (
	"fmt"

	"sync"

	"github.com/banbox/banbot/core"
	exgvenue "github.com/banbox/banbot/exg/venue"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"github.com/banbox/banexg/utils"
	"go.uber.org/zap"

	"github.com/banbox/banbot/internal/goroutine"
	ormSeries "github.com/banbox/banbot/orm/series"
	"github.com/banbox/banbot/pkg/banio"
)

// priceStreamKey is the single subscription key of the mark-price stream (it has no pairs).
const priceStreamKey = "*"

// stream is one websocket data kind of a Miner. Subscription bookkeeping (PairSubs), the retry back-off, the
// status gate, the worker lifecycle and the clean-up on exit are the same for trades, mark prices, order books and
// klines; a kind only supplies how it watches and how it republishes one drained batch of updates. A new kind of
// market data is one more stream value: its watch and its encode function.
type stream[T any] struct {
	m *Miner
	// name is the retry-wait key ("watchTrades") and subject the name used in logs ("trades").
	name, subject string
	// label names the stream in the recovery log ("Trade").
	label string
	subs  *PairSubs
	// enabled optionally vetoes the stream (mark prices exist only on contract markets).
	enabled func() bool
	// prepare runs before each watch call with the pairs it covers.
	prepare func(pairs []string)
	// watch subscribes the pairs (all of them again on a recovery) and returns the update channel.
	watch func(pairs []string) (<-chan T, *errs.Error)
	// publish republishes one drained batch of updates to the spider clients.
	publish func(batch []T)
	// reset runs when the worker starts (state that must not outlive a connection).
	reset func()
}

// start subscribes the pairs not subscribed yet and, on the first successful watch, runs the worker that
// republishes the updates until the spider stops or the adapter closes the channel.
func (s *stream[T]) start(pairs []string) {
	m := s.m
	if m.spider.ctx.Err() != nil || (s.enabled != nil && !s.enabled()) {
		return
	}
	pairs = s.subs.GetNewSubs(pairs)
	if len(pairs) == 0 {
		return
	}
	if s.prepare != nil {
		s.prepare(pairs)
	}
	out, err := s.watch(pairs)
	if err != nil {
		s.subs.setStatus(0)
		m.retryWaits.SetFail(s.name)
		log.Error("watch "+s.subject+" fail", zap.String("exg", m.ExgName), zap.Strings("pairs", pairs), zap.Error(err))
		return
	}
	m.retryWaits.Reset(s.name)
	if s.subs.status() == 2 {
		return
	}
	s.subs.setStatus(2)
	log.Info("start watch "+s.subject, zap.String("exg", m.ExgName), zap.Int("num", s.subs.Len()))
	if s.reset != nil {
		s.reset()
	}
	m.spider.workers.Add(1)
	goroutine.Go(m.spider.ctx, "spider.stream[T].start", func() {
		defer m.spider.workers.Done()
		defer func() {
			s.subs.setStatus(0)
			m.retryWaits.SetFail(s.name)
			log.Info("watch "+s.subject+" stopped", zap.String("exg", m.ExgName))
		}()
		for {
			batch, ok := readSpiderBatch(m.spider.ctx, out)
			if !ok {
				return
			}
			s.publish(batch)
		}
	})
}

// recover resubscribes a stream whose worker stopped, once its back-off elapsed.
func (s *stream[T]) recover(minerKey string, curMS int64) {
	num := s.subs.Len()
	if num > 0 && s.subs.status() == 0 && curMS > s.m.retryWaits.NextRetry(s.name) {
		log.Info("Recovering "+s.label+" subscription", zap.String("miner", minerKey), zap.Int("pairs", num))
		s.start(nil)
	}
}

// recoverer is the type-erased view of a stream the subscription monitor works with.
type recoverer interface {
	recover(minerKey string, curMS int64)
}

// recoverable lists the streams the monitor restarts. Mark prices are not restarted: the next SubPairs call does.
func (m *Miner) recoverable() []recoverer {
	return []recoverer{m.klineStream(), m.tradeStream(), m.bookStream()}
}

func (m *Miner) tradeStream() *stream[*banexg.Trade] {
	return &stream[*banexg.Trade]{
		m: m, name: "watchTrades", subject: "trades", label: "Trade", subs: m.Trades,
		watch: func(pairs []string) (<-chan *banexg.Trade, *errs.Error) {
			watcher, err := exgvenue.Require[banexg.TradeWatcher](m.exchange)
			if err != nil {
				return nil, err
			}
			return watcher.WatchTrades(pairs, nil)
		},
		publish: func(batch []*banexg.Trade) {
			pairTrades := make(map[string][]*banexg.Trade)
			for _, t := range batch {
				pairTrades[t.Symbol] = append(pairTrades[t.Symbol], t)
			}
			for pair, items := range pairTrades {
				topic := m.topic(KindTrade, pair)
				err := m.spider.publish(topic, banio.FrameHeader{}, func(e *banio.Enc) error { return EncodeTrades(e, items) })
				if err != nil {
					log.Error("broadCast trade fail", zap.String("pair", pair), zap.Error(err))
				}
			}
		},
	}
}

func (m *Miner) bookStream() *stream[*banexg.OrderBook] {
	return &stream[*banexg.OrderBook]{
		m: m, name: "watchOdBooks", subject: "odBooks", label: "OrderBook", subs: m.Depths,
		watch: func(pairs []string) (<-chan *banexg.OrderBook, *errs.Error) {
			watcher, err := exgvenue.Require[banexg.OrderBookWatcher](m.exchange)
			if err != nil {
				return nil, err
			}
			return watcher.WatchOrderBooks(pairs, 0, nil)
		},
		publish: func(batch []*banexg.OrderBook) {
			pairBook := make(map[string]*banexg.OrderBook)
			for _, dep := range batch {
				pairBook[dep.Symbol] = dep
			}
			for pair, dep := range pairBook {
				err := m.spider.publish(m.topic(KindDepth, pair), banio.FrameHeader{}, func(e *banio.Enc) error {
					EncodeBook(e, dep)
					return nil
				})
				if err != nil {
					log.Error("broadCast odBook fail", zap.String("pair", pair), zap.Error(err))
				}
			}
		},
	}
}

func (m *Miner) priceStream() *stream[map[string]float64] {
	return &stream[map[string]float64]{
		m: m, name: "watchPrices", subject: "prices", label: "Price", subs: m.Prices,
		enabled: func() bool { return m.exchange.IsContract(m.Market) },
		watch: func([]string) (<-chan map[string]float64, *errs.Error) {
			watcher, err := exgvenue.Require[banexg.MarkPriceWatcher](m.exchange)
			if err != nil {
				return nil, err
			}
			return watcher.WatchMarkPrices(nil, map[string]interface{}{banexg.ParamUpdateSpeed: 1000})
		},
		publish: func(batch []map[string]float64) {
			for _, item := range batch {
				if err := m.publishPrices(item); err != nil {
					log.Error("broadCast price fail", zap.String("exg", m.ExgName), zap.Error(err))
				}
			}
		},
	}
}

// klineStream watches the finest timeframe of the market (1m); the larger timeframes are fetched by the write
// queue consumer. The pushed bars are republished as uohlcv series and their last prices as the price message.
func (m *Miner) klineStream() *stream[*banexg.PairTFKline] {
	const timeFrame = "1m"
	tfSecs := utils.TFToSecs(timeFrame)
	gaps := m.gapMonitor()
	// The candlestick is received, sent to the robot, and saved to the database
	handle := func(pair string, arr []*banexg.Kline) {
		lastNotify, ok := gaps.last(pair)
		if !ok {
			log.Warn("no pair lasts: " + fmt.Sprintf("%s.%s.%s", m.ExgName, m.Market, pair))
			return
		}
		exs, symbolErr := m.Deps.Symbols.ResolveExchange(m.exchange, pair)
		if symbolErr != nil {
			log.Warn("kline symbol not found", zap.String("pair", pair), zap.Error(symbolErr))
			return
		}
		rows := ormSeries.KLinesToSeries(exs, timeFrame, arr, nil, false, false)
		err := m.spider.PublishSeries(m.topic(KindUOHLCV, pair), exs.ID, tfSecs, 1, rows)
		gaps.observe(pair, lastNotify, m.Deps.UTCStamp())
		if err != nil {
			log.Error("broadCast kline fail", zap.String("pair", pair), zap.Error(err))
		}
	}
	return &stream[*banexg.PairTFKline]{
		m: m, name: "watchKLines", subject: "kline", label: "KLine", subs: m.KLines,
		prepare: func(pairs []string) { gaps.seed(pairs, m.Deps.TimeMS()) },
		watch: func(pairs []string) (<-chan *banexg.PairTFKline, *errs.Error) {
			jobs := make([][2]string, 0, len(pairs))
			for _, p := range pairs {
				jobs = append(jobs, [2]string{p, timeFrame})
			}
			watcher, err := exgvenue.Require[banexg.OHLCVWatcher](m.exchange)
			if err != nil {
				return nil, err
			}
			return watcher.WatchOHLCVs(jobs, nil)
		},
		reset: gaps.restart,
		publish: func(klines []*banexg.PairTFKline) {
			cache := map[string][]*banexg.Kline{}
			prices := map[string]float64{}
			for _, val := range klines {
				prices[val.Symbol] = val.Close
				arr := cache[val.Symbol]
				if len(arr) > 0 {
					last := arr[len(arr)-1]
					if last.Time == val.Time && val.Volume > last.Volume {
						arr[len(arr)-1] = &val.Kline
					}
				} else {
					cache[val.Symbol] = append(arr, &val.Kline)
				}
			}
			// the latest kline price (the mark price deviates a bit more)
			if err := m.publishPrices(prices); err != nil {
				log.Error("broadCast price fail", zap.String("exg", m.ExgName), zap.Error(err))
			}
			for key, arr := range cache {
				handle(key, arr)
			}
		},
	}
}

func (m *Miner) watchTrades(pairs []string)  { m.tradeStream().start(pairs) }
func (m *Miner) watchOdBooks(pairs []string) { m.bookStream().start(pairs) }
func (m *Miner) watchPrices()                { m.priceStream().start([]string{priceStreamKey}) }
func (m *Miner) watchKLines(pairs []string)  { m.klineStream().start(pairs) }

// gapMonitor watches the arrival interval of the pushed klines. It keeps the time of the last push per pair and
// the market-wide average interval, and warns when a pair stays silent for much longer than that average (the
// feed may have lost data, or the venue simply had no change to push).
type gapMonitor struct {
	mu    sync.Mutex
	lasts map[string]int64 // last push time per pair (ms)
	ema   *core.Ema
	set   *core.NumSet
}

func newGapMonitor() *gapMonitor {
	g := &gapMonitor{lasts: make(map[string]int64)}
	g.restart()
	return g
}

// restart drops the interval statistics of the previous connection; the last push times survive it.
func (g *gapMonitor) restart() {
	ema := core.NewEMA(0.1)
	g.mu.Lock()
	g.ema = ema
	// the average interval of all pairs is folded into the EMA every 5s
	g.set = core.NewNumSet(5000, func(_ int64, data map[string]float64) {
		var sum float64
		for _, v := range data {
			sum += v
		}
		ema.Update(sum / float64(len(data)))
	})
	g.mu.Unlock()
}

// seed starts the clock of the pairs not seen before.
func (g *gapMonitor) seed(pairs []string, nowMS int64) {
	g.mu.Lock()
	for _, p := range pairs {
		if _, ok := g.lasts[p]; !ok {
			g.lasts[p] = nowMS
		}
	}
	g.mu.Unlock()
}

func (g *gapMonitor) last(pair string) (int64, bool) {
	g.mu.Lock()
	v, ok := g.lasts[pair]
	g.mu.Unlock()
	return v, ok
}

// observe records a push of the pair at nowMS (at most one sample per second) and warns on an abnormal gap.
func (g *gapMonitor) observe(pair string, lastNotify, nowMS int64) {
	var intvMS float64
	g.mu.Lock()
	ema, set := g.ema, g.set
	if nowMS > lastNotify+900 {
		if lastNotify > 0 {
			intvMS = float64(nowMS - lastNotify)
			set.Update(nowMS, pair, intvMS)
		}
		g.lasts[pair] = nowMS
	}
	g.mu.Unlock()
	if ema.Age > 3 && intvMS > ema.Val*5 {
		// more than 5 times the average interval: data may be lost (or the venue pushed nothing as nothing changed)
		log.Warn("ohlcv interval too big, may lost data", zap.String("k", pair),
			zap.Float64("intv", intvMS), zap.Float64("avgIntv", ema.Val))
	}
}

// gapMonitor returns the monitor of the miner (created on first use for a miner built without newMiner).
func (m *Miner) gapMonitor() *gapMonitor {
	m.gapOnce.Do(func() {
		if m.gaps == nil {
			m.gaps = newGapMonitor()
		}
	})
	return m.gaps
}

// topic names a stream of this miner's market.
func (m *Miner) topic(kind uint8, symbol string) banio.Topic {
	return banio.Topic{Kind: kind, Venue: m.ExgName, Market: m.Market, Symbol: symbol}
}

// publishPrices sends the last prices of symbols of this miner's market.
func (m *Miner) publishPrices(prices map[string]float64) error {
	return m.spider.publish(m.topic(KindPrice, ""), banio.FrameHeader{}, func(e *banio.Enc) error {
		EncodePrices(e, prices)
		return nil
	})
}
