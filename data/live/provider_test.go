package live

import (
	"fmt"
	"net"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/banbox/banbot/strat/engine"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/data/pipeline"
	"github.com/banbox/banbot/data/replay"
	"github.com/banbox/banbot/data/spider"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/pkg/banio"
	"github.com/banbox/banbot/pkg/cliui"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banbot/series"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

type providerBlockingConn struct {
	net.Conn
	readStarted chan struct{}
	once        sync.Once
}

func TestRuntimeProvidersRequireExplicitStrategyState(t *testing.T) {
	if provider, err := replay.NewHistProvider(&data.RuntimeDeps{
		Env: &rtenv.Env{},
	}, nil, nil, nil, false, nil); err == nil || provider != nil {
		t.Fatalf("historical provider = %#v, error = %v", provider, err)
	}
	if provider, err := NewLiveProvider(&data.RuntimeDeps{
		Env: &rtenv.Env{},
	}, nil, nil); err == nil || provider != nil {
		t.Fatalf("live provider = %#v, error = %v", provider, err)
	}
}

func (c *providerBlockingConn) Read(buf []byte) (int, error) {
	c.once.Do(func() { close(c.readStarted) })
	return c.Conn.Read(buf)
}

func TestLiveProviderCloseConcurrentWithRunForever(t *testing.T) {

	serverConn, clientConn := net.Pipe()
	t.Cleanup(func() { _ = serverConn.Close() })
	conn := &providerBlockingConn{Conn: clientConn, readStarted: make(chan struct{})}
	client := &banio.ClientIO{RunMode: core.RunModeLive, BanConn: banio.BanConn{
		Conn:      conn,
		Data:      map[string]interface{}{},
		Listens:   map[string]banio.ConnCB{},
		Ready:     true,
		DoConnect: func(*banio.BanConn) {},
	}}
	provider := &LiveProvider{SeriesWatcher: &SeriesWatcher{ClientIO: client}}
	loopDone := make(chan struct{})
	go func() {
		_ = provider.LoopMain()
		close(loopDone)
	}()

	select {
	case <-conn.readStarted:
	case <-time.After(time.Second):
		t.Fatal("live provider loop did not start reading")
	}

	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := provider.Close(); err != nil {
				t.Errorf("close live provider: %v", err)
			}
		}()
	}
	wg.Wait()

	select {
	case <-loopDone:
	case <-time.After(time.Second):
		t.Fatal("concurrent Close did not terminate live provider loop")
	}
	if !client.IsClosed() {
		t.Fatal("client connection remained open after Close")
	}
}

func TestLiveProviderCloseWaitsForSocketHandler(t *testing.T) {

	serverConn, clientConn := net.Pipe()
	server := &banio.BanConn{Conn: serverConn, Ready: true}
	t.Cleanup(func() { _ = server.Close() })
	entered := make(chan struct{})
	release := make(chan struct{})
	client := &banio.ClientIO{RunMode: core.RunModeLive, BanConn: banio.BanConn{
		Conn: clientConn,
		Data: map[string]interface{}{},
		Listens: map[string]banio.ConnCB{"block": func(*banio.IOMsgRaw) {
			close(entered)
			<-release
		}},
		Ready: true,
	}}
	provider := &LiveProvider{SeriesWatcher: &SeriesWatcher{ClientIO: client}}
	loopDone := make(chan struct{})
	go func() {
		_ = provider.LoopMain()
		close(loopDone)
	}()
	if err := server.Write(&banio.IOMsgRaw{Action: "block"}); err != nil {
		t.Fatalf("write blocking message: %v", err)
	}
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("socket handler did not start")
	}

	closeDone := make(chan struct{})
	go func() {
		_ = provider.Close()
		provider.Join()
		close(closeDone)
	}()
	select {
	case <-closeDone:
		t.Fatal("Close returned before socket handler completed")
	case <-time.After(50 * time.Millisecond):
	}
	close(release)
	select {
	case <-closeDone:
	case <-time.After(time.Second):
		t.Fatal("Close did not join socket handler")
	}
	select {
	case <-loopDone:
	case <-time.After(time.Second):
		t.Fatal("Close did not terminate socket loop")
	}
}

type stubDataFeeder struct {
	sid          int32
	symbol       string
	states       []*pipeline.BarAssembler
	warmLog      *[]string
	onNewDataFn  func()
	onNewDataErr *errs.Error
	waitStarted  chan struct{}
	waitRelease  <-chan struct{}
	waitOnce     sync.Once
	warmStarted  chan struct{}
	warmRelease  <-chan struct{}
	warmOnce     sync.Once
}

type providerCallbackTracker struct {
	entered atomic.Int32
	left    atomic.Int32
}

type providerLifecycleRecorder struct {
	close func()
	wait  func()
}

func (r *providerLifecycleRecorder) EnterCallback() bool { return true }

func (r *providerLifecycleRecorder) LeaveCallback() {}

func (r *providerLifecycleRecorder) OnClose(call func()) {
	r.close = call
}

func (r *providerLifecycleRecorder) OnCloseWait(call func()) {
	r.wait = call
}

func TestLiveProviderRegistersDirectRuntimeLifecycle(t *testing.T) {
	recorder := &providerLifecycleRecorder{}
	provider := &LiveProvider{Deps: &data.RuntimeDeps{
		Env:       &rtenv.Env{},
		Callbacks: recorder}}
	provider.registerLifecycle()
	provider.registerLifecycle()
	if recorder.close == nil || recorder.wait == nil {
		t.Fatal("provider did not register both lifecycle phases")
	}
	recorder.close()
	if !provider.handlerStop {
		t.Fatal("provider stop hook did not close handler admission")
	}
	recorder.wait()
	// The once guard must not replace the callbacks on a repeated registration.
	if recorder.close == nil || recorder.wait == nil {
		t.Fatal("provider lifecycle registration was not stable")
	}
}

func (t *providerCallbackTracker) EnterCallback() bool {
	t.entered.Add(1)
	return true
}

func (t *providerCallbackTracker) LeaveCallback() {
	t.left.Add(1)
}

func (f *stubDataFeeder) GetSymbol() string { return f.symbol }

func (f *stubDataFeeder) GetSid() int32 { return f.sid }

func (f *stubDataFeeder) GetStates() []*pipeline.BarAssembler {
	if f.waitStarted != nil {
		f.waitOnce.Do(func() { close(f.waitStarted) })
		<-f.waitRelease
	}
	return f.states
}

func (f *stubDataFeeder) OnNewData(int64, []*orm.DataSeries) (bool, *errs.Error) {
	if f.onNewDataFn != nil {
		f.onNewDataFn()
	}
	return false, f.onNewDataErr
}

func (f *stubDataFeeder) SubTfs(tfs []string, _ bool) []string { return tfs }

func (f *stubDataFeeder) WarmTfs(_ int64, tfNums map[string]int, _ *cliui.PrgBar) (int64, map[string][2]int, *errs.Error) {
	if f.warmStarted != nil {
		f.warmOnce.Do(func() { close(f.warmStarted) })
		<-f.warmRelease
	}
	if f.warmLog != nil {
		*f.warmLog = append(*f.warmLog, fmt.Sprintf("%s:%d", f.symbol, tfNums["1h"]))
	}
	return 0, nil, nil
}

func TestLiveProviderHandlerStopsAfterFeederError(t *testing.T) {
	called := 0
	provider := &LiveProvider{
		Symbols: testSymbols(),
		OnDataSeries: func(*spider.SeriesMsg, []*orm.DataSeries) *errs.Error {
			called++
			return nil
		},
	}
	hold := &stubDataFeeder{onNewDataErr: errs.NewMsg(core.ErrDbReadFail, "enrichment failed")}
	provider.handlerWait.Add(1)
	provider.runHandler(hold, 60_000, &spider.SeriesMsg{Sid: 1}, []*orm.DataSeries{{TimeMS: 100}})
	if called != 0 {
		t.Fatalf("OnDataSeries called after feeder error: %d", called)
	}
}

// liveProviderTestDeps is the explicit "test"/"spot" live identity that series
// messages must match; the wall clock keeps unfinished-bar timing realistic.
func liveProviderTestDeps() *data.RuntimeDeps {
	return &data.RuntimeDeps{
		Env: &rtenv.Env{Clock: btime.NewClockState(false, nil)},

		ExchangeName: "test",
		MarketType:   "spot",
	}
}

func TestLiveProviderConcurrentCloseWaitsForSeriesHandlerAndStopsAdmission(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	var calls atomic.Int32
	feeder := &stubDataFeeder{sid: 1, symbol: "BTC/USDT", onNewDataFn: func() {
		if calls.Add(1) == 1 {
			close(entered)
		}
		<-release
	}}
	provider := &LiveProvider{
		Symbols:   testSymbols(),
		Deps:      liveProviderTestDeps(),
		FeederSet: data.FeederSet{Holders: map[int32]data.IDataFeeder{1: feeder}},
		SeriesWatcher: &SeriesWatcher{ClientIO: &banio.ClientIO{RunMode: core.RunModeLive, BanConn: banio.BanConn{
			Data:    map[string]interface{}{},
			Listens: map[string]banio.ConnCB{},
		}}},
	}
	handle := MakeOnSeriesMsg(provider)
	msg := &spider.SeriesMsg{
		Sid:          1,
		NotifySeries: spider.NotifySeries{TFSecs: 60, Interval: 60, Rows: []*orm.DataSeries{{TimeMS: 1}}},
	}
	handle(msg)
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("series handler did not start")
	}

	const closeCount = 8
	closeDone := make(chan struct{}, closeCount)
	for range closeCount {
		go func() {
			_ = provider.Close()
			provider.Join()
			closeDone <- struct{}{}
		}()
	}
	select {
	case <-closeDone:
		t.Fatal("concurrent Close returned before series handler completed")
	case <-time.After(50 * time.Millisecond):
	}
	handle(msg)
	close(release)
	for range closeCount {
		select {
		case <-closeDone:
		case <-time.After(time.Second):
			t.Fatal("concurrent Close did not join series handler")
		}
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("series handlers admitted after Close: calls=%d, want 1", got)
	}
}

func TestLiveProviderCallbackLeaseCoversHandlerLifetime(t *testing.T) {
	tracker := &providerCallbackTracker{}
	started := make(chan struct{})
	release := make(chan struct{})
	provider := &LiveProvider{
		Symbols: testSymbols(),
		FeederSet: data.FeederSet{Holders: map[int32]data.IDataFeeder{
			1: &stubDataFeeder{sid: 1, symbol: "BTC/USDT"},
		}},
		Deps: &data.RuntimeDeps{
			Env: &rtenv.Env{},

			Callbacks:    tracker,
			ExchangeName: "test",
			MarketType:   "spot",
		},
		SeriesWatcher: &SeriesWatcher{ClientIO: &banio.ClientIO{RunMode: core.RunModeLive, BanConn: banio.BanConn{
			Data:    map[string]interface{}{},
			Listens: map[string]banio.ConnCB{},
		}}},
	}
	provider.OnDataSeries = func(*spider.SeriesMsg, []*orm.DataSeries) *errs.Error {
		close(started)
		<-release
		return nil
	}

	msg := &spider.SeriesMsg{
		Sid:          1,
		NotifySeries: spider.NotifySeries{TFSecs: 60, Interval: 60, Rows: []*orm.DataSeries{{TimeMS: 1}}},
	}
	MakeOnSeriesMsg(provider)(msg)
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("provider callback did not start")
	}

	joined := make(chan struct{})
	go func() {
		_ = provider.Stop()
		provider.Join()
		close(joined)
	}()
	select {
	case <-joined:
		t.Fatal("provider joined before callback release")
	case <-time.After(50 * time.Millisecond):
	}
	if got := tracker.entered.Load(); got != 1 {
		t.Fatalf("callback lease enters = %d, want 1", got)
	}
	if got := tracker.left.Load(); got != 0 {
		t.Fatalf("callback lease left while handler was blocked: %d", got)
	}

	close(release)
	select {
	case <-joined:
	case <-time.After(time.Second):
		t.Fatal("provider did not join callback after release")
	}
	if got := tracker.left.Load(); got != 1 {
		t.Fatalf("callback lease leaves = %d, want 1", got)
	}
}

func TestLiveProviderCloseFromSeriesHandlerDoesNotDeadlock(t *testing.T) {
	for _, stop := range []struct {
		name string
		call func(*LiveProvider) *errs.Error
	}{
		{name: "Close", call: func(provider *LiveProvider) *errs.Error { return provider.Close() }},
		{name: "Stop", call: func(provider *LiveProvider) *errs.Error { return provider.Stop() }},
	} {
		t.Run(stop.name, func(t *testing.T) {
			closed := make(chan struct{})
			feeder := &stubDataFeeder{sid: 1, symbol: "BTC/USDT"}
			provider := &LiveProvider{
				Symbols:   testSymbols(),
				Deps:      liveProviderTestDeps(),
				FeederSet: data.FeederSet{Holders: map[int32]data.IDataFeeder{1: feeder}},
				SeriesWatcher: &SeriesWatcher{ClientIO: &banio.ClientIO{RunMode: core.RunModeLive, BanConn: banio.BanConn{
					Data:    map[string]interface{}{},
					Listens: map[string]banio.ConnCB{},
				}}},
			}
			provider.OnDataSeries = func(*spider.SeriesMsg, []*orm.DataSeries) *errs.Error {
				_ = stop.call(provider)
				close(closed)
				return nil
			}
			msg := &spider.SeriesMsg{
				Sid:          1,
				NotifySeries: spider.NotifySeries{TFSecs: 60, Interval: 60, Rows: []*orm.DataSeries{{TimeMS: 1}}},
			}
			MakeOnSeriesMsg(provider)(msg)
			select {
			case <-closed:
			case <-time.After(time.Second):
				t.Fatalf("LiveProvider.%s from series handler deadlocked", stop.name)
			}
			provider.Join()
		})
	}
}

func TestLiveProviderSeriesAdmissionCarriesIntoAsyncHandler(t *testing.T) {
	waitStarted := make(chan struct{})
	releaseWait := make(chan struct{})
	var calls atomic.Int32
	feeder := &stubDataFeeder{
		sid:         1,
		symbol:      "BTC/USDT",
		waitStarted: waitStarted,
		waitRelease: releaseWait,
		onNewDataFn: func() { calls.Add(1) },
	}
	provider := &LiveProvider{
		Symbols:   testSymbols(),
		Deps:      liveProviderTestDeps(),
		FeederSet: data.FeederSet{Holders: map[int32]data.IDataFeeder{1: feeder}},
		SeriesWatcher: &SeriesWatcher{ClientIO: &banio.ClientIO{RunMode: core.RunModeLive, BanConn: banio.BanConn{
			Data:    map[string]interface{}{},
			Listens: map[string]banio.ConnCB{},
		}}},
	}
	msg := &spider.SeriesMsg{
		Sid: 1,
		NotifySeries: spider.NotifySeries{
			TFSecs: 60, Interval: 10,
			Rows: []*orm.DataSeries{{TimeMS: 1, EndMS: 2, Values: map[string]any{
				"open": 1.0, "high": 1.0, "low": 1.0, "close": 1.0, "volume": 1.0,
			}}},
		},
	}
	handlerDone := make(chan struct{})
	go func() {
		MakeOnSeriesMsg(provider)(msg)
		close(handlerDone)
	}()
	select {
	case <-waitStarted:
	case <-time.After(time.Second):
		t.Fatal("series handler did not reach the admission boundary")
	}

	joinDone := make(chan struct{})
	go func() {
		if err := provider.Stop(); err != nil {
			t.Errorf("stop live provider: %v", err)
		}
		provider.Join()
		close(joinDone)
	}()
	select {
	case <-joinDone:
		t.Fatal("Stop/Join returned while admitted series handler was blocked")
	case <-time.After(50 * time.Millisecond):
	}
	close(releaseWait)
	select {
	case <-handlerDone:
	case <-time.After(time.Second):
		t.Fatal("series handler did not finish after release")
	}
	select {
	case <-joinDone:
	case <-time.After(time.Second):
		t.Fatal("Stop/Join did not wait for admitted async series handler")
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("admitted series handler calls = %d, want 1", got)
	}
}

func TestLiveProviderStopJoinSealsCallbackBeforeStateReset(t *testing.T) {
	batch := engine.NewBatchState()
	batch.SetLastBatchMS(123)
	entered := make(chan struct{})
	var calls atomic.Int32
	var resetTouches atomic.Int32
	provider := &LiveProvider{
		Symbols: testSymbols(),
		Deps:    liveProviderTestDeps(),
		FeederSet: data.FeederSet{Holders: map[int32]data.IDataFeeder{
			1: &stubDataFeeder{sid: 1, symbol: "BTC/USDT"},
		}},
		OnDataSeries: func(*spider.SeriesMsg, []*orm.DataSeries) *errs.Error {
			if batch.LastBatchMS() != 123 {
				resetTouches.Add(1)
			}
			if calls.Add(1) == 1 {
				close(entered)
			}
			return nil
		},
	}
	msg := &spider.SeriesMsg{
		Sid:          1,
		NotifySeries: spider.NotifySeries{TFSecs: 60, Interval: 60, Rows: []*orm.DataSeries{{TimeMS: 1}}},
	}

	MakeOnSeriesMsg(provider)(msg)
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("series callback did not start")
	}
	if err := provider.Stop(); err != nil {
		t.Fatal(err)
	}
	provider.Join()

	batch.Reset()
	MakeOnSeriesMsg(provider)(msg)
	if got := calls.Load(); got != 1 {
		t.Fatalf("callbacks after Stop/Join = %d, want 1", got)
	}
	if got := resetTouches.Load(); got != 0 {
		t.Fatalf("callback touched reset state %d times", got)
	}
}

func TestLiveProviderCloseJoinsWsCallbacksAndStopsAdmission(t *testing.T) {

	for _, msgType := range []string{core.WsSubTrade, core.WsSubDepth} {
		for _, stop := range []struct {
			name string
			call func(*LiveProvider) *errs.Error
		}{
			{name: "Close", call: func(provider *LiveProvider) *errs.Error { return provider.Close() }},
			{name: "Stop", call: func(provider *LiveProvider) *errs.Error { return provider.Stop() }},
		} {
			t.Run(msgType+"/"+stop.name, func(t *testing.T) {
				entered := make(chan struct{})
				release := make(chan struct{})
				var calls atomic.Int32
				strategy := &strat.TradeStrat{}
				strategy.OnData = func(*strat.StratJob, *strat.DataEvent) {
					calls.Add(1)
					close(entered)
					<-release
				}
				job := &strat.StratJob{Strat: strategy}
				strategies := engine.NewState()
				strategies.SetWsSubJobs(map[string]map[int32]map[*strat.StratJob]bool{
					msgType: {1: {job: true}},
				})
				provider := &LiveProvider{FeederSet: data.FeederSet{WsSubs: strategies.WsJobs(nil)}}
				invoke := func() {
					if msgType == core.WsSubTrade {
						makeOnTrade(provider)(testBTC(), []*banexg.Trade{{Symbol: "BTC/USDT"}})
					} else {
						makeOnDepth(provider)(testBTC(), &banexg.OrderBook{Symbol: "BTC/USDT"})
					}
				}
				go invoke()
				select {
				case <-entered:
				case <-time.After(time.Second):
					t.Fatal("websocket callback did not start")
				}

				joined := make(chan struct{})
				go func() {
					if err := stop.call(provider); err != nil {
						t.Errorf("stop live provider: %v", err)
					}
					provider.Join()
					close(joined)
				}()
				select {
				case <-joined:
					t.Fatal("Join returned before websocket callback completed")
				case <-time.After(50 * time.Millisecond):
				}
				invoke()
				close(release)
				select {
				case <-joined:
				case <-time.After(time.Second):
					t.Fatal("Join did not wait for websocket callback")
				}
				if got := calls.Load(); got != 1 {
					t.Fatalf("websocket callbacks admitted after %s: calls=%d, want 1", stop.name, got)
				}
			})
		}
	}
}

func TestProviderHoldersConcurrentWithSeriesRotation(t *testing.T) {
	const iterations = 1000
	newFeeder := func(ins *orm.Instrument, _ []string) (data.IDataFeeder, *errs.Error) {
		return &stubDataFeeder{
			sid:    ins.ID,
			symbol: ins.Symbol,
			states: []*pipeline.BarAssembler{{TimeFrame: "1m", TFSecs: 60, SubNextMS: 1}},
		}, nil
	}
	provider := &LiveProvider{
		Symbols: testSymbols(),
		Deps:    liveProviderTestDeps(),
		FeederSet: data.FeederSet{
			Deps: &data.RuntimeDeps{
				Env: &rtenv.Env{Symbols: testSymbols()},
			},
			Holders: map[int32]data.IDataFeeder{1: &stubDataFeeder{
				symbol: "BTC/USDT",
				states: []*pipeline.BarAssembler{{TimeFrame: "1m", TFSecs: 60, SubNextMS: 1}},
			}},
			NewFeeder: newFeeder,
			WsSubs:    engine.NewState().WsJobs(nil),
		},
	}
	var callbackCalls atomic.Int32
	holderObserved := make(chan struct{})
	var holderObservedOnce sync.Once
	provider.OnDataSeries = func(*spider.SeriesMsg, []*orm.DataSeries) *errs.Error {
		callbackCalls.Add(1)
		holderObservedOnce.Do(func() { close(holderObserved) })
		return nil
	}
	msg := &spider.SeriesMsg{
		Sid: 1,
		NotifySeries: spider.NotifySeries{
			TFSecs:   60,
			Interval: 60,
			Rows:     []*orm.DataSeries{{TimeMS: 1}},
		},
	}
	handle := MakeOnSeriesMsg(provider)
	// Establish the initial holder-observed state before rotation starts. Without
	// this handshake, a valid schedule can remove the only holder before the
	// series goroutine reaches getHolder.
	handle(msg)
	select {
	case <-holderObserved:
	case <-time.After(time.Second):
		t.Fatal("series callback did not observe the initial holder")
	}
	start := make(chan struct{})
	var wg sync.WaitGroup
	errsCh := make(chan *errs.Error, 1)
	wg.Add(2)
	go func() {
		defer wg.Done()
		<-start
		for range iterations {
			handle(msg)
		}
	}()
	go func() {
		defer wg.Done()
		<-start
		items := map[int32]map[string]int{1: {"1m": 1}}
		for i := 0; i < iterations; i++ {
			if i%2 == 0 {
				provider.FeederSet.UnSubPairs(1)
			} else {
				_, _, _, err := provider.FeederSet.SubWarmPairs(items, false, nil)
				if err != nil {
					select {
					case errsCh <- err:
					default:
					}
				}
			}
		}
	}()
	close(start)
	wg.Wait()
	if err := provider.Stop(); err != nil {
		t.Fatal(err)
	}
	provider.Join()
	select {
	case err := <-errsCh:
		t.Fatal(err)
	default:
	}
	if callbackCalls.Load() == 0 {
		t.Fatal("series callback never observed a holder")
	}
}

func TestWsCallbacksConcurrentWithSubscriptionRotation(t *testing.T) {
	var callbacks atomic.Int32
	job := &strat.StratJob{Strat: &strat.TradeStrat{Handlers: strat.Handlers{
		OnData: func(*strat.StratJob, *strat.DataEvent) {
			callbacks.Add(1)
			runtime.Gosched()
		},
	}}}
	strategies := engine.NewState()
	registry := strategies.WsJobs(nil)
	setJobs := func(pair int32) {
		strategies.SetWsSubJobs(map[string]map[int32]map[*strat.StratJob]bool{
			core.WsSubTrade: {pair: {job: true}},
			core.WsSubDepth: {pair: {job: true}},
		})
		registry.Refresh()
	}
	setJobs(1)
	provider := &LiveProvider{FeederSet: data.FeederSet{WsSubs: registry}}
	onTrade := makeOnTrade(provider)
	onDepth := makeOnDepth(provider)

	// The writer rotates the subscription until the reader is done, and the reader runs until it has observed the
	// subscription at least once: the outcome no longer depends on how the two goroutines get scheduled.
	const iterations = 1000
	start := make(chan struct{})
	readerDone := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		defer close(readerDone)
		<-start
		for i := 0; i < iterations || callbacks.Load() == 0; i++ {
			onTrade(testBTC(), []*banexg.Trade{{Symbol: "BTC/USDT"}})
			onDepth(testBTC(), &banexg.OrderBook{Symbol: "BTC/USDT"})
		}
	}()
	go func() {
		defer wg.Done()
		<-start
		for i := 0; ; i++ {
			select {
			case <-readerDone:
				return
			default:
			}
			if i%2 == 0 {
				setJobs(1)
			} else {
				setJobs(2)
			}
		}
	}()
	close(start)
	wg.Wait()
	if callbacks.Load() == 0 {
		t.Fatal("websocket callbacks never observed a subscription")
	}
}

func TestLiveProviderCallbacksUseInstanceWsRegistries(t *testing.T) {

	var callsA, callsB atomic.Int32
	jobA := &strat.StratJob{Strat: &strat.TradeStrat{Handlers: strat.Handlers{
		OnData: func(*strat.StratJob, *strat.DataEvent) { callsA.Add(1) },
	}}}
	jobB := &strat.StratJob{Strat: &strat.TradeStrat{Handlers: strat.Handlers{
		OnData: func(*strat.StratJob, *strat.DataEvent) { callsB.Add(1) },
	}}}
	newRegistry := func(job *strat.StratJob) series.WsJobs {
		strategies := engine.NewState()
		strategies.SetWsSubJobs(map[string]map[int32]map[*strat.StratJob]bool{
			core.WsSubTrade: {1: {job: true}},
		})
		return strategies.WsJobs(nil)
	}
	registryA := newRegistry(jobA)
	registryB := newRegistry(jobB)

	providerA := &LiveProvider{FeederSet: data.FeederSet{WsSubs: registryA}}
	providerB := &LiveProvider{FeederSet: data.FeederSet{WsSubs: registryB}}
	makeOnTrade(providerA)(testBTC(), []*banexg.Trade{{Symbol: "BTC/USDT"}})
	makeOnTrade(providerB)(testBTC(), []*banexg.Trade{{Symbol: "BTC/USDT"}})
	if err := (&replay.TradeFeeder{Instrument: testBTC(), WsSubs: registryA}).RunBatch(replay.TradeBatch{{Symbol: "BTC/USDT"}}); err != nil {
		t.Fatal(err)
	}
	if err := (&replay.TradeFeeder{Instrument: testBTC(), WsSubs: registryB}).RunBatch(replay.TradeBatch{{Symbol: "BTC/USDT"}}); err != nil {
		t.Fatal(err)
	}
	if got := callsA.Load(); got != 2 {
		t.Fatalf("runtime A callbacks = %d, want 2", got)
	}
	if got := callsB.Load(); got != 2 {
		t.Fatalf("runtime B callbacks = %d, want 2", got)
	}
	if err := providerA.Stop(); err != nil {
		t.Fatal(err)
	}
	if err := providerB.Stop(); err != nil {
		t.Fatal(err)
	}
	providerA.Join()
	providerB.Join()
}
