package ormtest

import (
	"context"
	"fmt"
	"time"

	"github.com/banbox/banbot/orm"
)

type ContextWithoutValues struct {
	context.Context
}

func (ContextWithoutValues) Value(any) any {
	panic("series table locks must not read context values")
}

func NewSeriesRepoTestInfo(prefix string) (*orm.SeriesInfo, int32) {
	suffix := time.Now().UnixNano()
	return &orm.SeriesInfo{
		Name:      "macro_test",
		TimeFrame: "1d",
		Binding: orm.SeriesBinding{
			Table:      fmt.Sprintf("%s_%d", prefix, suffix),
			TimeColumn: "ts",
			EndColumn:  "end_ms",
			SIDColumn:  "sid",
			Fields:     []orm.SeriesField{{Name: "value", Type: "float", Role: "value"}},
		},
	}, int32(suffix%1_000_000 + 3_000_000)
}

func HasSeriesGap(spans []*orm.SRange, startMS, endMS int64) bool {
	for _, span := range spans {
		if !span.HasData && span.StartMs == startMS && span.StopMs == endMS {
			return true
		}
	}
	return false
}
