package orm

import (
	"fmt"
)

// srangeSidsPredicates is the table filter of the sid listing: one regex predicate per verified table (none for
// every table) and its arguments.
func SrangeSidsPredicates(tables []string) ([]string, []any) {
	var predicates []string
	args := make([]any, 0, len(tables))
	for _, t := range tables {
		args = append(args, VerifyTablePrefix(t)+"_.*")
		predicates = append(predicates, fmt.Sprintf("tbl ~ $%d", len(args)))
	}
	return predicates, args
}

// verifyKlineSource is the Tables entry that selects the bars of every family.
const VerifyKlineSource = "kline"

// verifyTablePrefix is the sranges.tbl prefix a Tables entry selects: the kline source is stored in the bar
// tables of the families.
func VerifyTablePrefix(table string) string {
	if table == VerifyKlineSource {
		return "bar"
	}
	return table
}
