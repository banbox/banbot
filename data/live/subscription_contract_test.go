package live

import (
	"context"
	"strings"
	"testing"

	"github.com/banbox/banbot/data/source"
	"github.com/banbox/banbot/orm"
)

func TestSubscriptionEventCompileAndInstallationBoundaries(t *testing.T) {
	catalog := source.NewDataSourceCatalog()
	src := newStubRegistrySource("contract_event")
	src.info.TimeFrame = "event"
	if err := catalog.RegisterDataSource(src); err != nil {
		t.Fatal(err)
	}
	sub := source.Subscription{Source: src.info.Name, Ins: &orm.Instrument{ID: 7}, TimeFrame: "event"}
	items, err := catalog.NormalizeSubscriptions([]source.Subscription{sub})
	if err != nil || len(items) != 1 || items[0].Frequency != orm.FrequencyEvent {
		t.Fatalf("event compile: %+v %v", items, err)
	}
	if _, err = catalog.ActivateDataSources(context.Background(), source.LegacySubscriptions(items), &stubDataSink{}); err != nil {
		t.Fatal(err)
	}
	if src.subscribeCount != 1 {
		t.Fatal("event source adapter was not called")
	}
	if err := catalog.EnsureSubscriptionsRange(context.Background(), &stubSeriesRepo{}, items, 1, 2); err != nil {
		t.Fatalf("event range bootstrap failed: %v", err)
	}
	if src.fetchCount != 1 {
		t.Fatal("event source historical adapter was not invoked")
	}
	sub.WarmupNum = 1
	if _, err := catalog.NormalizeSubscriptions([]source.Subscription{sub}); err == nil || !strings.Contains(err.Error(), "observation") {
		t.Fatalf("event count warmup: %v", err)
	}
}
