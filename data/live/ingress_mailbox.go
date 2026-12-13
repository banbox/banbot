package live

import (
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"github.com/banbox/banbot/data/spider"
	"github.com/banbox/banbot/internal/goroutine"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// The live ingress is a set of ordered mailboxes. A fixed number of workers each own the instruments whose sid
// hashes to them; a message goes into the bounded channel of its worker and is processed there, so
//
//   - messages of one instrument are processed one at a time in the order they arrived (the read loop of the
//     socket is the only producer), with no per-instrument lock and no goroutine per message;
//   - the state of an instrument (the open-bar gate, the bar assembler) belongs to its worker alone;
//   - the number of goroutines is constant.
//
// Backpressure is explicit. A message of closed bars is never dropped: when its mailbox is full the producer (the
// socket read loop) waits, which backs the stream up into TCP, and a warning names the wait every few seconds. An
// update of a bar that is still open is superseded by the next update, so when its mailbox is full it is dropped,
// counted and logged. Nothing is reordered either way.
const (
	defaultIngressQueue = 1024
	maxIngressWorkers   = 64
	ingressWarnEvery    = 5 * time.Second
)

// ingressItem is one unit of ingress work.
type ingressItem struct {
	msg    *spider.SeriesMsg // a message of the spider, processed as a whole
	target *seriesTarget     // or the delivery to one feeder, forwarded from the worker of another instrument
}

// ingressWorker owns the instruments of one hash bucket.
type ingressWorker struct {
	in   chan ingressItem
	wake chan struct{}
	// forwards are deliveries handed over by other workers; they never block the sender, so two workers that
	// forward to each other cannot deadlock on full mailboxes.
	fwdMu sync.Mutex
	fwd   []ingressItem
	slots map[int32]*ingressSlot // touched by this worker only
}

// ingressRing is the set of workers of a provider; the zero value is ready (it starts on first use).
type ingressRing struct {
	initOnce  sync.Once
	startOnce sync.Once
	stopOnce  sync.Once
	workers   []*ingressWorker
	wg        sync.WaitGroup
	dropped   atomic.Int64
	dropLog   atomic.Int64
}

func (p *LiveProvider) ingressWorkerNum() int {
	n := p.IngressWorkers
	if n <= 0 && p.Deps != nil {
		n = p.Deps.IngressWorkers()
	}
	if n <= 0 {
		n = runtime.GOMAXPROCS(0)
	}
	return max(1, min(n, maxIngressWorkers))
}

func (p *LiveProvider) ingressRing() *ingressRing {
	r := &p.ingress
	r.initOnce.Do(func() {
		queue := p.IngressQueue
		if queue <= 0 {
			queue = defaultIngressQueue
		}
		r.workers = make([]*ingressWorker, p.ingressWorkerNum())
		for i := range r.workers {
			r.workers[i] = &ingressWorker{
				in:    make(chan ingressItem, queue),
				wake:  make(chan struct{}, 1),
				slots: make(map[int32]*ingressSlot),
			}
		}
	})
	return r
}

// ingressKey is what an instrument is hashed by. The contracts of a product and the continuous instrument built
// from them share (scope, product), so they share a worker: the messages of the contracts reach the feeder of the
// continuous instrument in arrival order, with no hand-over between workers. An instrument without a product is
// hashed by its sid.
func (p *LiveProvider) ingressKey(sid int32) uint32 {
	if p.Symbols != nil {
		if ins := p.Symbols.BySID(sid); ins != nil && ins.Product != "" {
			h := uint32(2166136261)
			for _, s := range [2]string{ins.Scope, ins.Product} {
				for i := 0; i < len(s); i++ {
					h = (h ^ uint32(s[i])) * 16777619
				}
				h = (h ^ '/') * 16777619
			}
			return h
		}
	}
	return uint32(sid) * 0x9E3779B1
}

// pick is the worker that owns an instrument.
func (p *LiveProvider) pick(r *ingressRing, sid int32) *ingressWorker {
	return r.workers[int((p.ingressKey(sid)>>8)%uint32(len(r.workers)))]
}

// ingressSlot is the state of an instrument; only its worker (or a test that never started the ring) calls it.
func (p *LiveProvider) ingressSlot(sid int32) *ingressSlot {
	w := p.pick(p.ingressRing(), sid)
	slot := w.slots[sid]
	if slot == nil {
		slot = &ingressSlot{}
		w.slots[sid] = slot
	}
	return slot
}

// IngressDropped is the number of open-bar updates dropped because their mailbox was full.
func (p *LiveProvider) IngressDropped() int64 { return p.ingress.dropped.Load() }

func (p *LiveProvider) startIngress() *ingressRing {
	r := p.ingressRing()
	r.startOnce.Do(func() {
		for _, w := range r.workers {
			r.wg.Add(1)
			goroutine.Go(p.Deps.Context(), "live.LiveProvider.startIngress", func() { p.runIngress(r, w) })
		}
	})
	return r
}

// stopIngress ends the workers once nothing is admitted any more: it follows joinHandlers, which waits for
// every admitted item, so the mailboxes are empty.
func (p *LiveProvider) stopIngress() {
	r := &p.ingress
	r.startOnce.Do(func() {}) // a ring that was never started never will be
	r.stopOnce.Do(func() {
		for _, w := range r.workers {
			close(w.in)
		}
	})
	r.wg.Wait()
}

func (p *LiveProvider) ingressDone() <-chan struct{} {
	if p.Deps != nil {
		if ctx := p.Deps.Context(); ctx != nil {
			return ctx.Done()
		}
	}
	return nil
}

// submitSeries admits a message into the mailbox of its instrument.
func (p *LiveProvider) submitSeries(msg *spider.SeriesMsg) {
	if !p.beginHandler() {
		return
	}
	r := p.startIngress()
	w := p.pick(r, msg.Sid)
	if done := p.ingressDone(); done != nil {
		select {
		case <-done:
			p.leaveHandler()
			return
		default:
		}
	}
	item := ingressItem{msg: msg}
	select {
	case w.in <- item:
		return
	default:
	}
	if msg.Interval < msg.TFSecs {
		// the next update of the bar replaces this one
		p.dropUpdate(r, msg)
		p.leaveHandler()
		return
	}
	// closed bars are never dropped: the producer waits for room
	timer := time.NewTimer(ingressWarnEvery)
	defer timer.Stop()
	done := p.ingressDone()
	for {
		select {
		case w.in <- item:
			return
		case <-done:
			p.leaveHandler()
			return
		case <-timer.C:
			log.Warn("live ingress mailbox full: waiting for room for closed bars",
				zap.Int32("sid", msg.Sid), zap.Int("queued", len(w.in)), zap.Int("cap", cap(w.in)))
			timer.Reset(ingressWarnEvery)
		}
	}
}

func (p *LiveProvider) dropUpdate(r *ingressRing, msg *spider.SeriesMsg) {
	n := r.dropped.Add(1)
	now := time.Now().UnixMilli()
	if last := r.dropLog.Load(); now-last > ingressWarnEvery.Milliseconds() && r.dropLog.CompareAndSwap(last, now) {
		log.Warn("live ingress mailbox full: open-bar updates dropped", zap.Int32("sid", msg.Sid),
			zap.Int64("dropped", n), zap.Int("stream", msg.Interval))
	}
}

// forwardSeries hands the delivery to a feeder to the worker that owns the feeder's instrument.
func (p *LiveProvider) forwardSeries(target seriesTarget) {
	if p.Deps != nil && p.Deps.Callbacks != nil && !p.Deps.Callbacks.EnterCallback() {
		return
	}
	p.handlerWait.Add(1)
	w := p.pick(p.ingressRing(), target.ins.ID)
	w.fwdMu.Lock()
	w.fwd = append(w.fwd, ingressItem{target: &target})
	w.fwdMu.Unlock()
	select {
	case w.wake <- struct{}{}:
	default:
	}
}

func (w *ingressWorker) takeForwards() []ingressItem {
	w.fwdMu.Lock()
	batch := w.fwd
	w.fwd = nil
	w.fwdMu.Unlock()
	return batch
}

// runIngress is the loop of one worker. Once the runtime is cancelled it keeps taking items but only releases
// them, so a Join never waits for work that will not run.
func (p *LiveProvider) runIngress(r *ingressRing, w *ingressWorker) {
	defer r.wg.Done()
	done := p.ingressDone()
	cancelled := false
	handle := func(it ingressItem) {
		if cancelled {
			p.leaveHandler()
			return
		}
		p.processIngress(it)
	}
	for {
		for _, it := range w.takeForwards() {
			handle(it)
		}
		select {
		case it, ok := <-w.in:
			if !ok {
				for _, it := range w.takeForwards() {
					handle(it)
				}
				return
			}
			handle(it)
		case <-w.wake:
		case <-done:
			cancelled, done = true, nil
		}
	}
}

func (p *LiveProvider) processIngress(it ingressItem) {
	defer p.leaveHandler()
	if it.target != nil {
		p.deliverSeries(*it.target)
		return
	}
	p.ingestSeries(it.msg)
}
