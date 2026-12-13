package spider

import (
	"context"
	"testing"

	"github.com/banbox/banbot/data/source"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/series"
)

type stubSeriesSource struct {
	info           *orm.SeriesInfo
	version        string
	fetchCount     int
	subscribeCount int
	rows           []*orm.DataRecord
	subscribedSubs [][]*series.DataSub
	subscribeErr   error
	fetchErr       error
}

func newStubRegistrySource(name string) *stubSeriesSource {
	return &stubSeriesSource{
		info: &orm.SeriesInfo{
			Name:      name,
			TimeFrame: "1d",
			Binding: orm.SeriesBinding{
				Table:      name,
				TimeColumn: "ts",
				EndColumn:  "end_ms",
				SIDColumn:  "sid",
				Fields: []orm.SeriesField{
					{Name: "value", Type: "float", Role: "value"},
				},
			},
		},
	}
}

// resetDataSourcesForTest empties the static definition table for the test and
// returns a fresh runtime catalog.
func resetDataSourcesForTest(t *testing.T) *source.DataSourceCatalog {
	t.Helper()
	source.SourceDefinitions.mu.Lock()
	old := source.SourceDefinitions.factories
	source.SourceDefinitions.factories = make(map[string]source.DataSourceFactory)
	source.SourceDefinitions.mu.Unlock()
	t.Cleanup(func() {
		source.SourceDefinitions.mu.Lock()
		source.SourceDefinitions.factories = old
		source.SourceDefinitions.mu.Unlock()
	})
	return source.NewDataSourceCatalog()
}

func (s *stubSeriesSource) Info() *orm.SeriesInfo {
	return s.info
}

func (s *stubSeriesSource) Version() string {
	return s.version
}

func (s *stubSeriesSource) FetchHistory(ctx context.Context, sub *series.DataSub, startMS, endMS int64) ([]*orm.DataRecord, error) {
	s.fetchCount++
	if s.fetchErr != nil {
		return nil, s.fetchErr
	}
	return append([]*orm.DataRecord(nil), s.rows...), nil
}

func (s *stubSeriesSource) SubscribeLive(ctx context.Context, subs []*series.DataSub, sink source.DataSink) error {
	s.subscribeCount++
	cp := make([]*series.DataSub, 0, len(subs))
	for _, sub := range subs {
		if sub == nil {
			cp = append(cp, nil)
			continue
		}
		dup := *sub
		cp = append(cp, &dup)
	}
	s.subscribedSubs = append(s.subscribedSubs, cp)
	return s.subscribeErr
}

type stubDataSink struct{}

func (s stubDataSink) Emit(sub *series.DataSub, rows []*orm.DataRecord) error {
	return nil
}
