package live

import (
	"context"
	"math/rand"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/data/pipeline"
	"github.com/banbox/banbot/data/spider"
	"github.com/banbox/banbot/orm"
)

// ingressFixture is a provider with one recording feeder per instrument.
type ingressFixture struct {
	p       *LiveProvider
	ins     []*orm.Instrument
	feeders map[int32]*recordFeeder
}

func newIngressFixture(t testing.TB, pairs, workers, queue int, mutate func(*recordFeeder)) *ingressFixture {
	t.Helper()
	f := &ingressFixture{feeders: map[int32]*recordFeeder{}}
	holders := map[int32]data.IDataFeeder{}
	for i := 0; i < pairs; i++ {
		ins := &orm.Instrument{ID: int32(100 + i), Scope: "test", Kind: orm.KindSpot, Symbol: "P" + string(rune('A'+i%26)) + string(rune('a'+i/26)) + "/USDT", Base: "P", Quote: "USDT"}
		f.ins = append(f.ins, ins)
		fd := &recordFeeder{stubDataFeeder: &stubDataFeeder{sid: ins.ID, symbol: ins.Symbol, states: []*pipeline.BarAssembler{{TimeFrame: "1m", TFSecs: 60}}}}
		if mutate != nil {
			mutate(fd)
		}
		f.feeders[ins.ID] = fd
		holders[ins.ID] = fd
	}
	f.p = &LiveProvider{Symbols: testSymbols(f.ins...), Deps: liveProviderTestDeps(), FeederSet: data.FeederSet{Holders: holders},
		IngressWorkers: workers, IngressQueue: queue}
	return f
}

func (f *ingressFixture) msg(ins *orm.Instrument, ms int64, interval int) *spider.SeriesMsg {
	return &spider.SeriesMsg{Sid: ins.ID, NotifySeries: spider.NotifySeries{TFSecs: 60, Interval: interval,
		Rows: []*orm.DataSeries{seriesRow(ins.ID, ms, float64(ms))}}}
}

// Messages of one instrument reach its feeder in the order they were submitted, whatever the other instruments
// do, and the ingress runs on a constant number of goroutines.
func TestIngressKeepsOrderPerSidWithConstantGoroutines(t *testing.T) {
	const pairs, perPair, workers = 40, 400, 4
	f := newIngressFixture(t, pairs, workers, 64, nil)
	handle := MakeOnSeriesMsg(f.p)
	base := runtime.NumGoroutine()
	var peak atomic.Int64
	stop := make(chan struct{})
	var sampler sync.WaitGroup
	sampler.Add(1)
	go func() {
		defer sampler.Done()
		for {
			select {
			case <-stop:
				return
			default:
				if n := int64(runtime.NumGoroutine()); n > peak.Load() {
					peak.Store(n)
				}
				runtime.Gosched()
			}
		}
	}()
	next := make([]int64, pairs)
	rng := rand.New(rand.NewSource(5))
	for sent := 0; sent < pairs*perPair; {
		i := rng.Intn(pairs)
		if next[i] >= perPair {
			continue
		}
		handle(f.msg(f.ins[i], next[i]*60_000, 60))
		next[i]++
		sent++
	}
	f.p.joinHandlers()
	close(stop)
	sampler.Wait()
	for _, ins := range f.ins {
		rows := f.feeders[ins.ID].got()
		if len(rows) != perPair {
			t.Fatalf("%s got %d rows, want %d", ins.Symbol, len(rows), perPair)
		}
		for i, row := range rows {
			if row.TimeMS != int64(i)*60_000 {
				t.Fatalf("%s row %d is time %d: the feeder saw the messages out of order", ins.Symbol, i, row.TimeMS)
			}
		}
	}
	// the workers, the sampler and the test itself; a goroutine per message would show thousands
	if extra := int(peak.Load()) - base; extra > workers+4 {
		t.Fatalf("ingress used %d extra goroutines for %d workers", extra, workers)
	}
	f.p.Close()
	f.p.Join()
}

// A full mailbox makes the producer of a closed bar wait (the stream backs up into the socket), and drops an
// update of an open bar, counted; nothing is reordered and nothing admitted is lost.
func TestIngressBackpressureWaitsForClosedBarsAndDropsUpdates(t *testing.T) {
	release := make(chan struct{})
	entered := make(chan struct{}, 1)
	var first sync.Once
	f := newIngressFixture(t, 1, 1, 2, func(fd *recordFeeder) {
		fd.stubDataFeeder.onNewDataFn = func() {
			first.Do(func() { entered <- struct{}{} })
			<-release
		}
	})
	ins := f.ins[0]
	handle := MakeOnSeriesMsg(f.p)
	handle(f.msg(ins, 0, 60))
	<-entered // the worker is inside the feeder with message 0
	handle(f.msg(ins, 60_000, 60))
	handle(f.msg(ins, 120_000, 60)) // the mailbox (2) is full now
	returned := make(chan struct{})
	go func() { handle(f.msg(ins, 180_000, 60)); close(returned) }()
	select {
	case <-returned:
		t.Fatal("a closed bar was admitted into a full mailbox")
	case <-time.After(40 * time.Millisecond):
	}
	for i := 0; i < 5; i++ {
		handle(f.msg(ins, int64(240_000+i), 1)) // updates of an open bar: dropped
	}
	if got := f.p.IngressDropped(); got != 5 {
		t.Fatalf("dropped %d updates, want 5", got)
	}
	close(release)
	select {
	case <-returned:
	case <-time.After(2 * time.Second):
		t.Fatal("the waiting producer was never released")
	}
	f.p.joinHandlers()
	rows := f.feeders[ins.ID].got()
	var times []int64
	for _, r := range rows {
		times = append(times, r.TimeMS)
	}
	want := []int64{0, 60_000, 120_000, 180_000}
	if len(times) != len(want) {
		t.Fatalf("feeder rows %v, want %v", times, want)
	}
	for i := range want {
		if times[i] != want[i] {
			t.Fatalf("feeder rows %v, want %v", times, want)
		}
	}
	f.p.Close()
	f.p.Join()
}

// Close stops admission, Join drains what was admitted and ends the workers.
func TestIngressShutdownDrains(t *testing.T) {
	f := newIngressFixture(t, 8, 3, 16, nil)
	handle := MakeOnSeriesMsg(f.p)
	before := runtime.NumGoroutine()
	var admitted int
	for i := 0; i < 8*50; i++ {
		handle(f.msg(f.ins[i%8], int64(i/8)*60_000, 60))
		admitted++
	}
	f.p.Close()
	handle(f.msg(f.ins[0], 99*60_000, 60)) // after Close: refused
	f.p.Join()
	total := 0
	for _, ins := range f.ins {
		total += len(f.feeders[ins.ID].got())
	}
	if total != admitted {
		t.Fatalf("drained %d of %d admitted messages", total, admitted)
	}
	deadline := time.Now().Add(2 * time.Second)
	for runtime.NumGoroutine() > before && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if n := runtime.NumGoroutine(); n > before {
		t.Fatalf("ingress workers still running after Join: %d goroutines, %d before", n, before)
	}
}

// When the runtime is cancelled, queued work is released rather than processed, and Join returns.
func TestIngressCancelReleasesQueuedWork(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	release := make(chan struct{})
	entered := make(chan struct{}, 1)
	var once sync.Once
	f := newIngressFixture(t, 1, 1, 8, func(fd *recordFeeder) {
		fd.stubDataFeeder.onNewDataFn = func() {
			once.Do(func() { entered <- struct{}{} })
			<-release
		}
	})
	f.p.Deps.SubscriptionContext = ctx
	handle := MakeOnSeriesMsg(f.p)
	handle(f.msg(f.ins[0], 0, 60))
	<-entered
	for i := 1; i <= 5; i++ {
		handle(f.msg(f.ins[0], int64(i)*60_000, 60))
	}
	cancel()
	close(release)
	f.p.Close()
	done := make(chan struct{})
	go func() { f.p.Join(); close(done) }()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("Join hung after the runtime was cancelled")
	}
	if got := len(f.feeders[f.ins[0].ID].got()); got < 1 || got > 6 {
		t.Fatalf("feeder rows after cancel: %d", got)
	}
}

// A continuous instrument of another worker still gets the rows of its contracts.
func TestIngressForwardsToTheWorkerOfAnotherProduct(t *testing.T) {
	symbols, cont, a, b := contFixture()
	cont.Product = "" // hashed by its own sid, not with the contracts
	rollMS := int64(1_000_000)
	line := orm.NewFactorLine(cont.ID, []orm.AdjPoint{
		{StartMS: 0, Factor: 1, Share: 1, SubID: a.ID, Ins: a},
		{StartMS: rollMS, Factor: 0.98, Share: 1, SubID: b.ID, Ins: b},
	})
	feeder := &recordFeeder{stubDataFeeder: &stubDataFeeder{sid: cont.ID, symbol: cont.Symbol, states: []*pipeline.BarAssembler{{TimeFrame: "1m", TFSecs: 60}}}}
	p := &LiveProvider{Symbols: symbols, Deps: liveProviderTestDeps(), IngressWorkers: 8,
		FeederSet: data.FeederSet{Holders: map[int32]data.IDataFeeder{cont.ID: feeder}}}
	p.continuousJobs(cont, line, "1m", 0)
	handle := MakeOnSeriesMsg(p)
	for i := 0; i < 20; i++ {
		ms := int64(i) * 60_000
		handle(&spider.SeriesMsg{Sid: a.ID, NotifySeries: spider.NotifySeries{TFSecs: 60, Interval: 60, Rows: []*orm.DataSeries{seriesRow(a.ID, ms, 1)}}})
	}
	p.Close()
	p.Join()
	rows := feeder.got()
	if len(rows) != 17 { // the rows before the roll belong to contract a
		t.Fatalf("continuous feeder got %d rows, want 17", len(rows))
	}
	for i, row := range rows {
		if row.Sid != cont.ID || row.TimeMS != int64(i)*60_000 {
			t.Fatalf("row %d = sid %d time %d", i, row.Sid, row.TimeMS)
		}
	}
}

// BenchmarkIngressThroughput measures the mailbox ingress from submit to the feeder, for closed bars of many
// instruments (messages per second and allocations per message).
func BenchmarkIngressThroughput(b *testing.B) {
	for _, workers := range []int{1, 4, 8} {
		b.Run("workers="+string(rune('0'+workers)), func(b *testing.B) {
			const pairs = 64
			var sunk atomic.Int64
			f := newIngressFixture(b, pairs, workers, 1024, func(fd *recordFeeder) {
				fd.stubDataFeeder.onNewDataFn = func() { sunk.Add(1) }
			})
			handle := MakeOnSeriesMsg(f.p)
			msgs := make([]*spider.SeriesMsg, pairs)
			for i := range msgs {
				msgs[i] = f.msg(f.ins[i], 0, 60)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				handle(msgs[i%pairs])
			}
			f.p.joinHandlers()
			b.StopTimer()
			b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "msgs/s")
			f.p.Close()
			f.p.Join()
		})
	}
}
