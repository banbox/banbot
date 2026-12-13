package source

import (
	"context"
	"errors"
	"testing"

	"github.com/banbox/banbot/orm"
)

type observationSource struct {
	*stubSeriesSource
	start int64
	err   error
}

func (s *observationSource) WarmupStart(ctx context.Context, sub *orm.Subscription, anchor int64) (int64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	return s.start, s.err
}

func TestObservationWarmupFailureDoesNotInstallPartialPlan(t *testing.T) {
	base := newStubRegistrySource("event_failure")
	base.info.TimeFrame = "event"
	source := &observationSource{stubSeriesSource: base, start: 40, err: errors.New("visible history incomplete")}
	catalog := NewDataSourceCatalog()
	if err := catalog.RegisterDataSource(source); err != nil {
		t.Fatal(err)
	}
	sub := Subscription{Source: base.info.Name, Ins: &orm.Instrument{ID: 7}, TimeFrame: "event", WarmupNum: 2}
	if _, err := catalog.SubscriptionWarmupStart(context.Background(), []*orm.Subscription{&sub}, 100); err == nil {
		t.Fatal("incomplete history accepted")
	}
	source.err = nil
	for _, start := range []int64{-1, 100, 200} {
		source.start = start
		if _, err := catalog.SubscriptionWarmupStart(context.Background(), []*orm.Subscription{&sub}, 100); err == nil {
			t.Fatalf("invalid start %d accepted", start)
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := catalog.SubscriptionWarmupStart(ctx, []*orm.Subscription{&sub}, 100); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestEventRangeBootstrapRejectsFutureAndForeignRows(t *testing.T) {
	base := newStubRegistrySource("event_range")
	base.info.TimeFrame = "event"
	sub := &orm.Subscription{Source: base.info.Name, Ins: &orm.Instrument{ID: 7}, TimeFrame: "event"}
	for _, row := range []*orm.DataRecord{
		{Sid: 7, TimeMS: 200, EndMS: 201}, {Sid: 8, TimeMS: 100, EndMS: 101},
	} {
		base.rows = []*orm.DataRecord{row}
		repo := &stubSeriesRepo{}
		if err := NewDataSourceCatalog().EnsureSeriesRange(context.Background(), repo, base, sub, 100, 200); err == nil || repo.insertCalls != 0 {
			t.Fatalf("invalid observation written: %v", err)
		}
	}
}
