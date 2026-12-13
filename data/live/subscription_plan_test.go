package live

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/banbox/banbot/data/source"
	"github.com/banbox/banbot/orm"
)

type planManagedSource struct {
	*stubSeriesSource
	prepare func([]*orm.Subscription, source.DataSink) error
	handle  *planHandle
}

type planHandle struct {
	stopped atomic.Bool
	joined  atomic.Bool
	errCh   chan error
}

func (h *planHandle) Errors() <-chan error { return h.errCh }

func (h *planHandle) Stop() { h.stopped.Store(true) }

func (h *planHandle) Join() error { h.joined.Store(true); return nil }

func (s *planManagedSource) SubscribeManaged(_ context.Context, subs []*orm.Subscription, sink source.DataSink) (LiveSourceSubscription, error) {
	if s.handle == nil {
		s.handle = &planHandle{}
	}
	var err error
	if s.prepare != nil {
		err = s.prepare(subs, sink)
	}
	return s.handle, err
}

type planSink func(*orm.Subscription, []*orm.DataRecord) error

func (s planSink) Emit(sub *orm.Subscription, rows []*orm.DataRecord) error { return s(sub, rows) }

type planWarmupSink struct {
	planSink
	warm func(*orm.Subscription, []*orm.DataRecord) error
}

func (s planWarmupSink) Warmup(sub *orm.Subscription, rows []*orm.DataRecord) error {
	return s.warm(sub, rows)
}

type planEventSource struct {
	*planManagedSource
	start int64
}

type planReadyWaitSource struct {
	*stubSeriesSource
	handle *planReadyWaitHandle
}

type planReadyWaitHandle struct {
	cancel context.CancelFunc
	done   chan struct{}
}

func (h *planReadyWaitHandle) Stop() { h.cancel() }

func (h *planReadyWaitHandle) Join() error { <-h.done; return nil }

func (s *planReadyWaitSource) SubscribeManaged(ctx context.Context, _ []*orm.Subscription, sink source.DataSink) (LiveSourceSubscription, error) {
	_, cancel := context.WithCancel(ctx)
	s.handle = &planReadyWaitHandle{cancel: cancel, done: make(chan struct{})}
	go func() {
		defer close(s.handle.done)
		_ = sink.(interface{ AwaitLiveReady(context.Context) error }).AwaitLiveReady(context.Background())
	}()
	return s.handle, nil
}

func TestOptionalWarmupFailureUnblocksSourceReadinessBeforeJoin(t *testing.T) {
	c := source.NewDataSourceCatalog()
	src := &planReadyWaitSource{stubSeriesSource: newStubRegistrySource("waiting")}
	src.fetchErr = errors.New("history unavailable")
	if err := c.RegisterDataSource(src); err != nil {
		t.Fatal(err)
	}
	req := planRequest("waiting", 1)
	req.Required = false
	plan, err := c.CompileSubscriptionPlan(context.Background(), []source.SubscriptionRequest{req}, source.SubscriptionPlanOptions{AnchorMS: 86400000, EndMS: 86400000, RequireManagedLive: true})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	type installed struct {
		installation *SubscriptionInstallation
		err          error
	}
	done := make(chan installed, 1)
	go func() {
		installation, err := c.InstallLivePlan(ctx, plan, planSink(func(*orm.Subscription, []*orm.DataRecord) error { return nil }))
		done <- installed{installation, err}
	}()
	select {
	case result := <-done:
		if result.err != nil {
			t.Fatal(result.err)
		}
		if len(result.installation.Degradations()) != 1 {
			t.Fatal("optional warmup failure not preserved")
		}
		result.installation.Stop()
		if err := result.installation.Join(); err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		cancel()
		<-done
		t.Fatal("optional producer readiness deadlocked startup join")
	}
}

func (s *planEventSource) WarmupStart(context.Context, *orm.Subscription, int64) (int64, error) {
	return s.start, nil
}

func TestLiveSubscriptionHistoryReadinessPrecedesQueuedAdmission(t *testing.T) {
	const day int64 = 86400000
	for _, event := range []bool{false, true} {
		t.Run(fmt.Sprint(event), func(t *testing.T) {
			c := source.NewDataSourceCatalog()
			src := &planManagedSource{stubSeriesSource: newStubRegistrySource("history")}
			req := planRequest("history", 2)
			anchor := 2*day + 3
			src.rows = []*orm.DataRecord{{Sid: 7, TimeMS: 0, EndMS: day, Closed: true, Values: map[string]any{"value": 1.0, "custom": int64(9007199254740993), "null": nil}}, {Sid: 7, TimeMS: day, EndMS: 2 * day, Closed: true, Values: map[string]any{"value": 2.0}}}
			var source source.DataSource = src
			if event {
				anchor = 104
				req.Subscription.TimeFrame = "event"
				src.info = orm.NewSeriesInfo("history", "event", []orm.SeriesField{{Name: "value", Type: "float"}})
				src.rows[0].TimeMS, src.rows[0].EndMS = 7, 7
				src.rows[1].TimeMS, src.rows[1].EndMS = 103, 103
				source = &planEventSource{src, 7}
			}
			prepared, warmed, live := false, false, false
			src.prepare = func(subs []*orm.Subscription, sink source.DataSink) error {
				prepared = true
				return sink.Emit(subs[0], []*orm.DataRecord{{Sid: 7, TimeMS: anchor, EndMS: anchor, Values: map[string]any{"value": 3.0}}})
			}
			if err := c.RegisterDataSource(source); err != nil {
				t.Fatal(err)
			}
			plan, err := c.CompileSubscriptionPlan(context.Background(), []source.SubscriptionRequest{req}, source.SubscriptionPlanOptions{AnchorMS: anchor, EndMS: anchor, RequireManagedLive: true})
			if err != nil {
				t.Fatal(err)
			}
			sink := planWarmupSink{planSink: func(*orm.Subscription, []*orm.DataRecord) error {
				if !warmed {
					t.Fatal("live admitted before historical readiness")
				}
				live = true
				return nil
			}, warm: func(_ *orm.Subscription, rows []*orm.DataRecord) error {
				if !prepared || live || len(rows) != 2 || rows[0].Values["custom"] != int64(9007199254740993) {
					t.Fatal("startup order or concrete value lost")
				}
				if value, ok := rows[0].Values["null"]; !ok || value != nil {
					t.Fatal("NULL lost")
				}
				warmed = true
				return nil
			}}
			install, err := NewLiveSourceProvider(c).InstallSubscriptionPlan(context.Background(), plan, sink)
			if err != nil {
				t.Fatal(err)
			}
			if !live {
				t.Fatal("prepared live data never admitted")
			}
			install.Stop()
			if err := install.Join(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestLiveSubscriptionIncompleteHistoryFailsClosedAndJoins(t *testing.T) {
	const day int64 = 86400000
	for _, bad := range []string{"missing", "foreign", "unclosed", "future", "gap", "duplicate"} {
		t.Run(bad, func(t *testing.T) {
			c := source.NewDataSourceCatalog()
			src := &planManagedSource{stubSeriesSource: newStubRegistrySource("history")}
			src.rows = []*orm.DataRecord{{Sid: 7, TimeMS: 0, EndMS: day, Closed: true}, {Sid: 7, TimeMS: day, EndMS: 2 * day, Closed: true}}
			switch bad {
			case "missing":
				src.rows = src.rows[:1]
			case "foreign":
				src.rows[0].Sid = 8
			case "unclosed":
				src.rows[0].Closed = false
			case "future":
				src.rows[1].EndMS = 2*day + 10
			case "gap":
				src.rows[0].EndMS--
			case "duplicate":
				src.rows[1].TimeMS = 0
			}
			src.prepare = func(subs []*orm.Subscription, sink source.DataSink) error {
				return sink.Emit(subs[0], []*orm.DataRecord{{Sid: 7}})
			}
			if err := c.RegisterDataSource(src); err != nil {
				t.Fatal(err)
			}
			plan, err := c.CompileSubscriptionPlan(context.Background(), []source.SubscriptionRequest{planRequest("history", 2)}, source.SubscriptionPlanOptions{AnchorMS: 2 * day, EndMS: 2 * day, RequireManagedLive: true})
			if err != nil {
				t.Fatal(err)
			}
			called := false
			sink := planWarmupSink{planSink: func(*orm.Subscription, []*orm.DataRecord) error { called = true; return nil }, warm: func(*orm.Subscription, []*orm.DataRecord) error { called = true; return nil }}
			_, err = NewLiveSourceProvider(c).InstallSubscriptionPlan(context.Background(), plan, sink)
			if err == nil || called || !src.handle.stopped.Load() || !src.handle.joined.Load() {
				t.Fatalf("incomplete history admitted: %v", err)
			}
		})
	}
}

func planRequest(name string, warm int) source.SubscriptionRequest {
	return source.SubscriptionRequest{Subscription: source.Subscription{Source: name, TimeFrame: "1d", Ins: &orm.Instrument{ID: 7, Symbol: "asset"}, WarmupNum: warm, Fields: []string{"value"}}, Consumer: "factor", Required: true, MaxAgeMS: 100}
}

func TestSubscriptionStrictReadinessAndKlineRollback(t *testing.T) {
	c := source.NewDataSourceCatalog()
	legacy := newStubRegistrySource("legacy")
	if err := c.RegisterDataSource(legacy); err != nil {
		t.Fatal(err)
	}
	plan, err := c.CompileSubscriptionPlan(context.Background(), []source.SubscriptionRequest{planRequest("legacy", 0)}, source.SubscriptionPlanOptions{RequireManagedLive: true})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = c.InstallLivePlan(context.Background(), plan, planSink(func(*orm.Subscription, []*orm.DataRecord) error { return nil })); err == nil || legacy.subscribeCount != 0 {
		t.Fatal("strict unmanaged source started")
	}
	managed := &planManagedSource{stubSeriesSource: newStubRegistrySource("managed")}
	if err = c.RegisterDataSource(managed); err != nil {
		t.Fatal(err)
	}
	kline := planRequest("kline", 0)
	kline.Subscription.TimeFrame = "1m"
	kline.Subscription.Fields = []string{"close"}
	plan, err = c.CompileSubscriptionPlan(context.Background(), []source.SubscriptionRequest{planRequest("managed", 0), kline}, source.SubscriptionPlanOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = NewLiveSourceProvider(c).InstallSubscriptionPlan(context.Background(), plan, planSink(func(*orm.Subscription, []*orm.DataRecord) error { return nil })); err == nil || !managed.handle.joined.Load() {
		t.Fatal("kline failure did not join managed sources")
	}
}
