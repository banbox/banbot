package ormtest

import "github.com/banbox/banbot/orm"

type BarTransferCopy struct {
	Table string
	Cols  []string
	Rows  [][]any
}

// barArchiveValues is one row of a family with every column set, the columns in nulls NULL, and an extension.
func BarArchiveValues(fam *orm.BarFamily, seed float64, nulls ...string) map[string]any {
	values := map[string]any{"open": seed, "high": seed + 2, "low": seed - 1, "close": seed + 1, "volume": seed * 10}
	for i, f := range fam.Extra {
		if f.Type == "int" {
			values[f.Name] = int64(seed) + int64(i)
		} else {
			values[f.Name] = seed*100 + float64(i)
		}
	}
	for _, name := range nulls {
		values[name] = nil
	}
	values["my_ext"] = "note"
	return values
}

func BarNullableColumns(fam *orm.BarFamily) []string {
	var out []string
	for _, f := range fam.Extra {
		if !f.ZeroFill {
			out = append(out, f.Name)
		}
	}
	return out
}

func SlicesContain(items []string, want string) bool {
	for _, item := range items {
		if item == want {
			return true
		}
	}
	return false
}
