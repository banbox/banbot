package series

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormtest"
)

func TestSeriesPageByteBudgetSQLMapperStopsBeforeRetainingPartialPage(t *testing.T) {
	fields := orm.NormalizeSeriesFields(orm.SeriesSourceKline, []string{"signal"})
	makeRow := func(stamp int64, signal string) []any {
		row := make([]any, len(fields)+1)
		row[0] = stamp
		for i, field := range fields {
			if field == "signal" {
				row[i+1] = signal
			}
		}
		return row
	}
	baseline := ormtest.NewInterfaceRows([][]any{makeRow(1000, "small")})
	first, err := MapToSeriesFieldsWithContext(context.Background(), nil, "1m", fields, baseline, nil)
	if err != nil {
		t.Fatal(err)
	}
	limit, err := orm.DataSeriesBytes(first[0])
	if err != nil {
		t.Fatal(err)
	}
	for _, wideFirst := range []bool{false, true} {
		rows := [][]any{makeRow(1000, "small"), makeRow(2000, strings.Repeat("x", 10000)), makeRow(3000, "unread")}
		expectedScans := 2
		if wideFirst {
			rows[0] = rows[1]
			expectedScans = 1
		}
		tracked := &ormtest.BudgetTrackingRows{InterfaceRows: ormtest.NewInterfaceRows(rows)}
		got, err := MapToSeriesFieldsWithContext(orm.WithSeriesReadByteLimit(context.Background(), limit), nil, "1m", fields, tracked, nil)
		var budgetErr *orm.SeriesByteLimitError
		if !errors.As(err, &budgetErr) || got != nil || !tracked.Closed || tracked.Scanned != expectedScans {
			t.Fatalf("oversized SQL page retained/scanned: rows=%v err=%v closed=%v scans=%d", got, err, tracked.Closed, tracked.Scanned)
		}
	}
}
