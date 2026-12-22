package setup

import (
	"strconv"
	"strings"
)

// LineDiff returns a compact line diff (- removed, + added) and whether the
// texts differ. Output beyond limit lines is summarized.
func LineDiff(a, b string, limit int) (string, bool) {
	if a == b {
		return "", false
	}
	x, y := strings.Split(a, "\n"), strings.Split(b, "\n")
	// Trim the common prefix and suffix so the table stays small.
	start := 0
	for start < len(x) && start < len(y) && x[start] == y[start] {
		start++
	}
	endX, endY := len(x), len(y)
	for endX > start && endY > start && x[endX-1] == y[endY-1] {
		endX, endY = endX-1, endY-1
	}
	x, y = x[start:endX], y[start:endY]
	if len(x) > 4_000_000 || len(y) > 4_000_000 || len(x)*len(y) > 4_000_000 {
		return "changes are too large to diff line by line", true
	}
	table := make([][]int, len(x)+1)
	for i := range table {
		table[i] = make([]int, len(y)+1)
	}
	for i := len(x) - 1; i >= 0; i-- {
		for j := len(y) - 1; j >= 0; j-- {
			if x[i] == y[j] {
				table[i][j] = table[i+1][j+1] + 1
			} else {
				table[i][j] = max(table[i+1][j], table[i][j+1])
			}
		}
	}
	var out []string
	i, j := 0, 0
	for i < len(x) || j < len(y) {
		switch {
		case i < len(x) && j < len(y) && x[i] == y[j]:
			i, j = i+1, j+1
		case j < len(y) && (i == len(x) || table[i][j+1] >= table[i+1][j]):
			out = append(out, "+ "+y[j])
			j++
		default:
			out = append(out, "- "+x[i])
			i++
		}
	}
	if len(out) > limit {
		omitted := len(out) - limit
		out = append(out[:limit], "... "+strconv.Itoa(omitted)+" more changed lines")
	}
	return strings.Join(out, "\n"), true
}
