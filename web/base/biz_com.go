package base

import (
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg/errs"
)

func ArrSeriesRows(rows []*orm.DataSeries) ([][]float64, *errs.Error) {
	res := make([][]float64, 0, len(rows))
	for _, row := range rows {
		if row == nil {
			return nil, errs.NewMsg(core.ErrInvalidBars, "series row is nil")
		}
		open, err := row.OpenValue()
		if err != nil {
			return nil, errs.New(core.ErrInvalidBars, err)
		}
		high, err := row.HighValue()
		if err != nil {
			return nil, errs.New(core.ErrInvalidBars, err)
		}
		low, err := row.LowValue()
		if err != nil {
			return nil, errs.New(core.ErrInvalidBars, err)
		}
		closeVal, err := row.CloseValue()
		if err != nil {
			return nil, errs.New(core.ErrInvalidBars, err)
		}
		volume, err := row.VolumeValue()
		if err != nil {
			return nil, errs.New(core.ErrInvalidBars, err)
		}
		res = append(res, []float64{float64(row.TimeMS), open, high, low, closeVal, volume, row.BuyVolumeValue()})
	}
	return res, nil
}
