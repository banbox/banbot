// Package cite checks whether the numbers written in an answer can be traced to the data it was written from:
// the decoded results of tool calls, or a calculation the answer spells out. It is a number-format matcher, not
// a judgement about meaning: it only reports where each number was found and never changes the text.
//
// Precision is preferred over coverage. Text that is not a quantitative claim (code, links, dates, times, IDs,
// versions, ordinals, list and heading numbering, small bare integers) is not reported at all.
package cite

// Source is one piece of data the answer may quote.
type Source struct {
	ID, Tool, Label string
	AsOfMS          int64
	Truncated       bool
	Data            any // decoded JSON: maps, slices, numbers, strings
}

// Mark is one number of the answer.
type Mark struct {
	Start, End int    // UTF-8 byte offsets into the answer
	Text       string // answer[Start:End]
	SourceID   string // ID of the first source holding the number; empty when unfound or derived
	Found      bool   // the number is in a source, or is the result of a stated calculation on traced numbers
	Derived    bool   // Found through a calculation written in the answer ("a - b = c")
}

// Limits on untrusted input. Numbers past the answer limits are not reported. When a source is too large to be
// read whole, unfound numbers are not reported either, because their absence cannot be shown.
const (
	maxAnswerBytes = 256 << 10
	maxExemptBytes = 256 << 10
	maxClaims      = 2000
)

// Check reports the numbers of answer in order of appearance, each with the source it was found in. exempt holds
// the user's own words: numbers quoted from them are not reported.
//
// A number is found when a source holds a value that rounds to it at the precision it is written with, with
// thousands separators, k/M/B/万/亿 scales and the percent/fraction conversion applied. Sums, differences and
// other figures computed from the sources are unfound unless the answer writes the calculation out.
func Check(answer string, sources []Source, exempt []string) []Mark {
	if len(answer) > maxAnswerBytes {
		answer = answer[:maxAnswerBytes]
	}
	nums := claims(answer)
	if len(nums) == 0 {
		return nil
	}
	said := exemptIndex(exempt)
	index := make([]*values, len(sources))
	budget := newBudget()
	for i := range sources {
		index[i] = indexData(sources[i].Data, budget)
	}
	res := make([]result, len(nums))
	for i := range nums {
		n := &nums[i]
		if n.kind == plain {
			continue
		}
		if said.has(n, n.exactTol()) {
			res[i].exempt = true
			continue
		}
		for j, v := range index {
			if v.has(n, n.tol) {
				res[i].found, res[i].source = true, sources[j].ID
				break
			}
		}
	}
	derive(answer, nums, res)
	return marks(answer, nums, res, budget.exhausted)
}

type result struct {
	found, derived, exempt bool
	source                 string
}

func marks(answer string, nums []number, res []result, partial bool) []Mark {
	var out []Mark
	for i, n := range nums {
		r := res[i]
		// weak numbers (years, counts of bars or days, ...) are reported only when they are found
		if n.kind == plain || r.exempt || !r.found && (n.kind == weak || partial) {
			continue
		}
		out = append(out, Mark{Start: n.start, End: n.end, Text: answer[n.start:n.end],
			SourceID: r.source, Found: r.found, Derived: r.derived})
	}
	return out
}

func exemptIndex(exempt []string) *values {
	v := &values{}
	left := maxExemptBytes
	for _, s := range exempt {
		if len(s) > left {
			s = s[:left]
		}
		left -= len(s)
		v.addText(s, false)
	}
	v.sort()
	return v
}
