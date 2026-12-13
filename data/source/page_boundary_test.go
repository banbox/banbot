package source

import (
	"context"
	"errors"
	"testing"

	"github.com/banbox/banbot/orm"
)

func TestHistoryPageConsumerCancellationAtEOF(t *testing.T) {
	for _, paged := range []bool{false, true} {
		base := newStubRegistrySource("final_cancel")
		base.rows = []*orm.DataRecord{{TimeMS: 39, EndMS: 40}}
		var source DataSource = base
		if paged {
			source = &pagedTestSource{stubSeriesSource: base, page: func(context.Context, int64, int64, int) ([]*orm.DataRecord, error) { return base.rows, nil }}
		}
		ctx, cancel := context.WithCancel(context.Background())
		err := ReadSourceHistory(ctx, source, &Subscription{Source: base.info.Name, Ins: &orm.Instrument{ID: 7}}, 10, 40, 1, func([]*orm.DataRecord) error {
			cancel()
			return nil
		})
		if !errors.Is(err, context.Canceled) {
			t.Errorf("paged=%v completed after consumer cancellation: %v", paged, err)
		}
	}
}
