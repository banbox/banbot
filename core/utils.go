package core

import (
	"fmt"
	"maps"
	"slices"
	"strings"
)

/*
FormatPairGroups formats `[key]:pairs...` for logs, one block per key in key order:
【key】
(count): Pair1 Pair2 ...
Pairs are printed as given; nothing is parsed out of them.
*/
func FormatPairGroups(items map[string][]string, doSort bool) string {
	var b strings.Builder
	for _, key := range slices.Sorted(maps.Keys(items)) {
		arr := items[key]
		if doSort {
			slices.Sort(arr)
		}
		b.WriteString(fmt.Sprintf("【%s】\n", key))
		b.WriteString(fmt.Sprintf("(%d): %s\n", len(arr), strings.Join(arr, " ")))
	}
	return b.String()
}

/*
SplitSymbol
return Base，Quote，Settle，Identifier
*/
func SplitSymbol(pair string) (string, string, string, string) {
	parts := splitSymbolParts(pair)
	return parts[0], parts[1], parts[2], parts[3]
}

func splitSymbolParts(pair string) [4]string {
	var parts [4]string
	start := 0
	for field := 0; field < len(parts); field++ {
		rel := strings.IndexAny(pair[start:], "/:-")
		if rel < 0 {
			parts[field] = pair[start:]
			break
		}
		parts[field] = pair[start : start+rel]
		start += rel + 1
	}
	return parts
}
