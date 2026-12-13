package runtime

import (
	"sync"
	"testing"
	"time"

	"github.com/banbox/banbot/biz/orders"
	"github.com/banbox/banbot/core"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/rpc"
	"github.com/banbox/banbot/strat"
)

type signalSink struct {
	mu   sync.Mutex
	msgs []*rpc.SignalOrderMsg
}

func (s *signalSink) send(m *rpc.SignalOrderMsg) error {
	s.mu.Lock()
	s.msgs = append(s.msgs, m)
	s.mu.Unlock()
	return nil
}

func (s *signalSink) wait(t *testing.T, n int) []*rpc.SignalOrderMsg {
	t.Helper()
	for i := 0; i < 200; i++ {
		s.mu.Lock()
		got := append([]*rpc.SignalOrderMsg(nil), s.msgs...)
		s.mu.Unlock()
		if len(got) >= n {
			return got
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("signal messages < %d: got %d", n, len(s.msgs))
	return nil
}

func TestSignalPushOnFill(t *testing.T) {
	f := newNotifyHubFixture(t, func(map[string]interface{}) {})
	sink := &signalSink{}
	signalPushMu.Lock()
	signalPushSink[f.rt] = sink.send
	signalPushMu.Unlock()
	f.rt.Config = config.NewSnapshot(&config.Config{SignalPush: &config.SignalPushConfig{Enable: true, Secret: "sec", MaxDelaySecs: 30}})
	f.rt.Core.SetEnv(core.EnvProd)

	symbol := &orm.Instrument{ID: 1, Symbol: "BTC"}
	od, err := f.manager.EnterOrder(symbol, "ws", &strat.EnterReq{CommandID: "open", Tag: "remote", Infos: map[string]string{"max_delay_secs": "7"}})
	if err != nil || od == nil {
		t.Fatal(od, err)
	}
	if _, err = f.manager.ExitOrder(od, &strat.ExitReq{CommandID: "close", Tag: "done"}); err != nil {
		t.Fatal(err)
	}
	msgs := sink.wait(t, 2)
	enter, exit := msgs[0], msgs[1]
	if enter.LocalID != orders.SignalEnterLocalID(od) || enter.EntryLocalID != "" || enter.Secret != "sec" || enter.Tag != "remote" || enter.MaxDelaySecs != 7 {
		t.Fatalf("enter: %+v", enter)
	}
	if exit.EntryLocalID != enter.LocalID || exit.Tag != "done" || exit.LocalID == enter.LocalID {
		t.Fatalf("exit: %+v", exit)
	}
}

func TestSignalPushDisabledOrNotLive(t *testing.T) {
	f := newNotifyHubFixture(t, func(map[string]interface{}) {})
	sink := &signalSink{}
	signalPushMu.Lock()
	signalPushSink[f.rt] = sink.send
	signalPushMu.Unlock()
	f.rt.Config = config.NewSnapshot(&config.Config{SignalPush: &config.SignalPushConfig{Enable: true, Secret: "sec"}})
	f.rt.Core.SetEnv(core.EnvDryRun) // dry run / backtest never pushes
	symbol := &orm.Instrument{ID: 1, Symbol: "BTC"}
	if _, err := f.manager.EnterOrder(symbol, "ws", &strat.EnterReq{CommandID: "open", Tag: "remote"}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(100 * time.Millisecond)
	if len(sink.msgs) != 0 {
		t.Fatalf("pushed outside live: %v", sink.msgs)
	}
}
