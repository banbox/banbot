package live

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/banbox/banbot/data/source"
	"github.com/banbox/banbot/orm"
)

func TestFailedOptionalSourceIsSubscribedAgain(t *testing.T) {
	first, most := sourceRetryFirst, sourceRetryMax
	sourceRetryFirst, sourceRetryMax = 5*time.Millisecond, 20*time.Millisecond
	t.Cleanup(func() { sourceRetryFirst, sourceRetryMax = first, most })

	c := source.NewDataSourceCatalog()
	required := &planManagedSource{stubSeriesSource: newStubRegistrySource("required")}
	optional := &planManagedSource{stubSeriesSource: newStubRegistrySource("optional"), handle: &planHandle{errCh: make(chan error, 1)}}
	var calls atomic.Int32
	sinks := make(chan source.DataSink, 8)
	var subscribed atomic.Pointer[orm.Subscription]
	optional.prepare = func(subs []*orm.Subscription, sink source.DataSink) error {
		subscribed.Store(subs[0])
		switch calls.Add(1) {
		case 1:
			return nil
		case 2:
			return errors.New("still offline")
		}
		sinks <- sink
		return nil
	}
	for _, src := range []source.DataSource{required, optional} {
		if err := c.RegisterDataSource(src); err != nil {
			t.Fatal(err)
		}
	}
	req := planRequest("optional", 0)
	req.Required = false
	plan, err := c.CompileSubscriptionPlan(context.Background(), []source.SubscriptionRequest{planRequest("required", 0), req}, source.SubscriptionPlanOptions{AnchorMS: 86400000, EndMS: 86400000, RequireManagedLive: true})
	if err != nil {
		t.Fatal(err)
	}
	var rows atomic.Int32
	install, err := InstallLivePlan(context.Background(), c, plan, planSink(func(sub *orm.Subscription, _ []*orm.DataRecord) error {
		if sub.Source == "optional" {
			rows.Add(1)
		}
		return nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	// the handle of the first subscription reports the outage
	optional.handle.errCh <- errors.New("connection lost")
	var sink source.DataSink
	select {
	case sink = <-sinks:
	case <-time.After(30 * time.Second):
		t.Fatal("the source was not subscribed again")
	}
	for deadline := time.Now().Add(30 * time.Second); len(install.Degradations()) != 0; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("still degraded: %+v", install.Degradations())
		}
	}
	if err := sink.Emit(subscribed.Load(), nil); err != nil {
		t.Fatal(err)
	}
	if rows.Load() != 1 {
		t.Fatalf("the restored source delivered %d rows", rows.Load())
	}
	install.Stop()
	if err := install.Join(); err != nil {
		t.Fatal(err)
	}
}

type flakyHistorySource struct {
	*planManagedSource
	reads atomic.Int32
}

func (s *flakyHistorySource) FetchHistory(context.Context, *orm.Subscription, int64, int64) ([]*orm.DataRecord, error) {
	if s.reads.Add(1) < 3 {
		return nil, errors.New("history unavailable")
	}
	return []*orm.DataRecord{{Sid: 7, TimeMS: 0, EndMS: 86400000, Closed: true, Values: map[string]any{"value": 1.0}}}, nil
}

// An optional source whose warm-up read failed is warmed again, with backoff, before it is subscribed again.
func TestFailedWarmupReadIsRetried(t *testing.T) {
	first, most := sourceRetryFirst, sourceRetryMax
	sourceRetryFirst, sourceRetryMax = 5*time.Millisecond, 20*time.Millisecond
	t.Cleanup(func() { sourceRetryFirst, sourceRetryMax = first, most })

	c := source.NewDataSourceCatalog()
	optional := &flakyHistorySource{planManagedSource: &planManagedSource{stubSeriesSource: newStubRegistrySource("optional")}}
	var subscribes atomic.Int32
	optional.prepare = func([]*orm.Subscription, source.DataSink) error { subscribes.Add(1); return nil }
	if err := c.RegisterDataSource(optional); err != nil {
		t.Fatal(err)
	}
	req := planRequest("optional", 1)
	req.Required = false
	plan, err := c.CompileSubscriptionPlan(context.Background(), []source.SubscriptionRequest{req}, source.SubscriptionPlanOptions{AnchorMS: 86400000, EndMS: 86400000, RequireManagedLive: true})
	if err != nil {
		t.Fatal(err)
	}
	var warmed atomic.Int32
	install, err := InstallLivePlan(context.Background(), c, plan, planWarmupSink{
		planSink: func(*orm.Subscription, []*orm.DataRecord) error { return nil },
		warm: func(_ *orm.Subscription, rows []*orm.DataRecord) error {
			warmed.Add(int32(len(rows)))
			return nil
		}})
	if err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(30 * time.Second); len(install.Degradations()) != 0 || warmed.Load() == 0; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("still degraded after %d reads: %+v", optional.reads.Load(), install.Degradations())
		}
	}
	if warmed.Load() != 1 || optional.reads.Load() != 3 || subscribes.Load() != 2 {
		t.Fatalf("warmed %d rows, %d reads, %d subscriptions", warmed.Load(), optional.reads.Load(), subscribes.Load())
	}
	install.Stop()
	if err := install.Join(); err != nil {
		t.Fatal(err)
	}
}
