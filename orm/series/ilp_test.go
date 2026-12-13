package series

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/storage"
)

func TestSeriesRowSourceMatchesFamilyColumns(t *testing.T) {
	fam := orm.BarFamilyByName(orm.BarFamilyCrypto)
	row := &orm.DataSeries{Sid: 3, TimeMS: 60_000, Values: map[string]any{"open": 1.0, "close": 2.0, "my_ext": "x"}}
	req := klineBulkInsert(fam, "1m", []*orm.DataSeries{row}, true)
	if req.Table != fam.Table("1m") || req.Cols[0] != "sid" || req.Cols[1] != "ts" || req.Cols[len(req.Cols)-1] != "my_ext" || !req.Idempotent {
		t.Fatalf("request = %+v", req)
	}
	if req.Types[1] != storage.ColTimestamp || req.Types[2] != storage.ColFloat64 {
		t.Fatalf("types = %v", req.Types)
	}
	src := req.Source()
	vals := make([]any, len(req.Cols))
	if !src.Next() {
		t.Fatal("no row")
	}
	src.Fill(vals)
	if vals[0] != int32(3) || !vals[1].(time.Time).Equal(time.UnixMilli(60_000)) || vals[2] != 1.0 {
		t.Fatalf("values = %v", vals)
	}
	pg := klineBulkInsert(fam, "1m", []*orm.DataSeries{row}, false)
	if pg.Cols[1] != "time" || pg.Idempotent {
		t.Fatalf("pg request = %+v", pg)
	}
	psrc := pg.Source()
	psrc.Next()
	psrc.Fill(vals)
	if vals[1] != int64(60_000) {
		t.Fatalf("pg time = %v", vals[1])
	}
}

// BenchmarkInsertBuilderLegacy is the parameterized multi-row INSERT builder the ILP path replaced (SQL text and
// argument construction only; the statement is not sent).
func BenchmarkInsertBuilderLegacy(b *testing.B) {
	rows := ormtest.IlpBenchRows(500)
	colsPerRow := len(ormtest.IlpBenchCols)
	b.ReportAllocs()
	b.ResetTimer()
	for n := 0; n < b.N; n++ {
		var sb strings.Builder
		sb.WriteString("insert into bar_crypto_1m (" + strings.Join(QuoteSeriesFields(ormtest.IlpBenchCols), ", ") + ") values ")
		args := make([]any, 0, len(rows)*colsPerRow)
		for k, row := range rows {
			if k > 0 {
				sb.WriteByte(',')
			}
			p := k*colsPerRow + 1
			sb.WriteByte('(')
			for col := 0; col < colsPerRow; col++ {
				if col > 0 {
					sb.WriteByte(',')
				}
				sb.WriteString(fmt.Sprintf("$%d", p+col))
			}
			sb.WriteByte(')')
			args = append(args, row...)
		}
		_ = sb.String()
		_ = args
	}
}
