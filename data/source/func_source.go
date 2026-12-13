package source

import (
	"context"
	"fmt"

	"github.com/banbox/banbot/orm"
	ormSeries "github.com/banbox/banbot/orm/series"
	"github.com/banbox/banbot/series"
)

type FetchHistoryFunc func(ctx context.Context, sub *series.DataSub, startMS, endMS int64) ([]*orm.DataRecord, error)

type SubscribeLiveFunc func(ctx context.Context, subs []*series.DataSub, sink DataSink) error

type FuncDataSource struct {
	info      *orm.SeriesInfo
	fetch     FetchHistoryFunc
	subscribe SubscribeLiveFunc
}

func NewFuncDataSource(info *orm.SeriesInfo, fetch FetchHistoryFunc, subscribe SubscribeLiveFunc) (*FuncDataSource, error) {
	if fetch == nil {
		return nil, fmt.Errorf("data source fetch function is required")
	}
	if err := ormSeries.ValidateSeriesInfo(info); err != nil {
		return nil, err
	}
	return &FuncDataSource{
		info:      info,
		fetch:     fetch,
		subscribe: subscribe,
	}, nil
}

// RegisterFuncDataSource registers a function-backed data source definition
// for every Runtime created afterwards (static, init-time registration).
func RegisterFuncDataSource(info *orm.SeriesInfo, fetch FetchHistoryFunc, subscribe SubscribeLiveFunc) error {
	factory, err := funcDataSourceFactory(info, fetch, subscribe)
	if err != nil {
		return err
	}
	return RegisterDataSourceFactory(info.Name, factory)
}

// RegisterFuncDataSource adds a function-backed source to this runtime catalog.
func (c *DataSourceCatalog) RegisterFuncDataSource(info *orm.SeriesInfo, fetch FetchHistoryFunc, subscribe SubscribeLiveFunc) error {
	factory, err := funcDataSourceFactory(info, fetch, subscribe)
	if err != nil {
		return err
	}
	return c.RegisterDataSourceFactory(info.Name, factory)
}

func funcDataSourceFactory(info *orm.SeriesInfo, fetch FetchHistoryFunc, subscribe SubscribeLiveFunc) (DataSourceFactory, error) {
	if _, err := NewFuncDataSource(info, fetch, subscribe); err != nil {
		return nil, err
	}
	return func() DataSource {
		// FuncDataSource stores immutable callback definitions. Copy the schema
		// too, so runtime-local providers cannot mutate a shared binding.
		infoCopy := *info
		infoCopy.Binding.Fields = append([]orm.SeriesField(nil), info.Binding.Fields...)
		src, _ := NewFuncDataSource(&infoCopy, fetch, subscribe)
		return src
	}, nil
}

func (s *FuncDataSource) Info() *orm.SeriesInfo {
	if s == nil {
		return nil
	}
	return s.info
}

func (s *FuncDataSource) FetchHistory(ctx context.Context, sub *series.DataSub, startMS, endMS int64) ([]*orm.DataRecord, error) {
	if s == nil || s.fetch == nil {
		return nil, fmt.Errorf("data source fetch function is required")
	}
	return s.fetch(ctx, sub, startMS, endMS)
}

func (s *FuncDataSource) SubscribeLive(ctx context.Context, subs []*series.DataSub, sink DataSink) error {
	if s == nil {
		return fmt.Errorf("data source is nil")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.subscribe == nil {
		return nil
	}
	return s.subscribe(ctx, subs, sink)
}

var _ DataSource = (*FuncDataSource)(nil)
