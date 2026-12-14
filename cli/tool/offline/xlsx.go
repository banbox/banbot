package offline

import (
	"github.com/banbox/banexg/errs"
	"github.com/xuri/excelize/v2"
)

// readXlsx reads the rows of an .xlsx sheet (the first sheet when `sheet` is empty), dropping the row index column.
func readXlsx(path, sheet string) ([][]string, *errs.Error) {
	f, err_ := excelize.OpenFile(path)
	if err_ != nil {
		return nil, errs.New(errs.CodeIOReadFail, err_)
	}
	defer f.Close()
	if sheet == "" {
		sheet = f.GetSheetName(0)
	}
	rows, err_ := f.Rows(sheet)
	if err_ != nil {
		return nil, errs.New(errs.CodeIOReadFail, err_)
	}
	var res [][]string
	for rows.Next() {
		opts := rows.GetRowOpts()
		if opts.Hidden {
			continue
		}
		cells, err_ := rows.Columns()
		if err_ != nil {
			return nil, errs.New(errs.CodeIOReadFail, err_)
		}
		if len(cells) > 1 {
			// skip row index
			res = append(res, cells[1:])
		}
	}
	return res, nil
}
