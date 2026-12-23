package series

import (
	"context"
	"fmt"
	"strings"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banexg/errs"
)

// pgKlineExtras returns the extension columns of the bar table (every column that is not one of the family) with
// their SQL types.
func (q Store) pgKlineExtras(ctx context.Context, fam *orm.BarFamily, table string) (names, types []string, err *errs.Error) {
	rows, err_ := q.DB.Query(ctx, `SELECT attname, format_type(atttypid, atttypmod) FROM pg_attribute
WHERE attrelid = to_regclass($1) AND attnum > 0 AND NOT attisdropped ORDER BY attname`, table)
	if err_ != nil {
		return nil, nil, storage.NewDbErr(core.ErrDbReadFail, err_)
	}
	defer rows.Close()
	for rows.Next() {
		var name, sqlType string
		if err_ = rows.Scan(&name, &sqlType); err_ != nil {
			return nil, nil, storage.NewDbErr(core.ErrDbReadFail, err_)
		}
		if !fam.Reserved(name) {
			names, types = append(names, name), append(types, sqlType)
		}
	}
	if err_ = rows.Err(); err_ != nil {
		return nil, nil, storage.NewDbErr(core.ErrDbReadFail, err_)
	}
	return names, types, nil
}

// preparePgAggExtras adds the source's extension columns to the target table and copies into the bars about to
// replace stored ones the values those have in extension columns the bars have no value for, so a column of that
// timeframe only (KLineSeriesStore) survives the rebuild.
func (q Store) preparePgAggExtras(ctx context.Context, fam *orm.BarFamily, targetTbl string, sid int32, names, types []string,
	bars []*orm.DataSeries) *errs.Error {
	if len(bars) == 0 {
		return nil
	}
	have, _, err := q.pgKlineExtras(ctx, fam, targetTbl)
	if err != nil {
		return err
	}
	existing := make(map[string]bool, len(have))
	for _, name := range have {
		existing[name] = true
	}
	for i, name := range names {
		if existing[name] {
			continue
		}
		if _, err_ := q.DB.Exec(ctx, fmt.Sprintf("ALTER TABLE %s ADD COLUMN IF NOT EXISTS %s %s",
			storage.QuoteIdent(targetTbl), storage.QuoteIdent(name), types[i])); err_ != nil {
			return storage.NewDbErr(core.ErrDbExecFail, err_)
		}
	}
	if len(have) == 0 {
		return nil
	}
	rows, err_ := q.DB.Query(ctx, fmt.Sprintf("SELECT time, %s FROM %s WHERE sid = $1 AND time >= $2 AND time <= $3",
		strings.Join(QuoteSeriesFields(have), ", "), storage.QuoteIdent(targetTbl)), sid, bars[0].TimeMS, bars[len(bars)-1].TimeMS)
	if err_ != nil {
		return storage.NewDbErr(core.ErrDbReadFail, err_)
	}
	return fillStoredExtras(rows, have, bars)
}
