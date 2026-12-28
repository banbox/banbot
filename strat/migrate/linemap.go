package migrate

import (
	"bytes"
	"go/scanner"
	"go/token"
	"sort"
)

// stage is the transformation of one rewrite step: the text edits applied to a source, then gofmt of the edited text.
// It maps byte offsets of the source before the step to the source after it and back, so a site found in any
// intermediate source of a multi-pass migration can be reported in the coordinates of both the original file and the
// rewritten file.
type stage struct {
	src   []byte // the source before the step
	edits []edit // ascending, non-overlapping, in offsets of the source before the step
	// moved aligns the tokens of the text the edits replaced with the tokens of the text they wrote (built on first use)
	moved *editTokens
	// tokens of the edited text before gofmt and of the formatted result (gofmt keeps the tokens except for optional
	// commas and semicolons it adds or drops), with the matching token index of the other side, -1 for none
	preStarts, postStarts []int
	preToPost, postToPre  []int
	approx                bool // the tokens before and after gofmt could not be matched: lines of this step are approximate
}

// newStage records the step that turned an edited text (the source with edits applied) into its gofmt output.
func newStage(src []byte, edits []edit, edited, formatted []byte) *stage {
	s := &stage{src: src, edits: append([]edit(nil), edits...)}
	sort.SliceStable(s.edits, func(i, j int) bool {
		if s.edits[i].start != s.edits[j].start {
			return s.edits[i].start < s.edits[j].start
		}
		return s.edits[i].end < s.edits[j].end // an insertion at the start of a replaced range goes first
	})
	preKeys, postKeys := tokenKeys(edited, &s.preStarts), tokenKeys(formatted, &s.postStarts)
	var ok bool
	if s.preToPost, s.postToPre, ok = alignKeys(preKeys, postKeys); !ok {
		s.approx = true
	}
	return s
}

// maxAlignCells bounds the size of the token alignment of a stage; a larger one maps by edit instead.
const maxAlignCells = 16_000_000

// alignKeys matches the equal tokens of two sequences in order (a longest common subsequence after trimming the
// common prefix and suffix). aToB[i] is the index of the token of b matched to a[i], -1 when there is none. ok is
// false when the part between the common ends is too large to align.
func alignKeys(a, b []string) (aToB, bToA []int, ok bool) {
	aToB, bToA = make([]int, len(a)), make([]int, len(b))
	for i := range aToB {
		aToB[i] = -1
	}
	for j := range bToA {
		bToA[j] = -1
	}
	lo := 0
	for lo < len(a) && lo < len(b) && a[lo] == b[lo] {
		aToB[lo], bToA[lo] = lo, lo
		lo++
	}
	ea, eb := len(a), len(b)
	for ea > lo && eb > lo && a[ea-1] == b[eb-1] {
		ea--
		eb--
		aToB[ea], bToA[eb] = eb, ea
	}
	midA, midB := a[lo:ea], b[lo:eb]
	if len(midA) == 0 || len(midB) == 0 {
		return aToB, bToA, true
	}
	if len(midA)*len(midB) > maxAlignCells {
		return aToB, bToA, false
	}
	lcs := make([][]int32, len(midA)+1)
	for i := range lcs {
		lcs[i] = make([]int32, len(midB)+1)
	}
	for i := len(midA) - 1; i >= 0; i-- {
		for j := len(midB) - 1; j >= 0; j-- {
			if midA[i] == midB[j] {
				lcs[i][j] = lcs[i+1][j+1] + 1
			} else {
				lcs[i][j] = max(lcs[i+1][j], lcs[i][j+1])
			}
		}
	}
	for i, j := 0, 0; i < len(midA) && j < len(midB); {
		switch {
		case midA[i] == midB[j]:
			aToB[lo+i], bToA[lo+j] = lo+j, lo+i
			i++
			j++
		case lcs[i+1][j] >= lcs[i][j+1]:
			i++
		default:
			j++
		}
	}
	return aToB, bToA, true
}

// editTokens aligns the tokens of all text the edits of a stage replaced (in source order) with the tokens of all text
// they wrote: a rewrite often keeps original code inside a larger replacement, or moves it to another place
// (a function literal becomes a method elsewhere), and a site in that code keeps its identity there.
type editTokens struct {
	oldAbs, newAbs     []int // token offsets in the source / in the edited text
	oldToNew, newToOld []int // matched token index, -1 when the token has no counterpart
}

func (s *stage) tokens() *editTokens {
	if s.moved != nil {
		return s.moved
	}
	t := &editTokens{}
	var oldKeys, newKeys []string
	delta := 0
	for _, e := range s.edits {
		var rel []int
		oldKeys = append(oldKeys, tokenKeys(s.src[e.start:e.end], &rel)...)
		for _, r := range rel {
			t.oldAbs = append(t.oldAbs, e.start+r)
		}
		rel = nil
		newKeys = append(newKeys, tokenKeys([]byte(e.text), &rel)...)
		for _, r := range rel {
			t.newAbs = append(t.newAbs, e.start+delta+r)
		}
		delta += len(e.text) - (e.end - e.start)
	}
	t.oldToNew, t.newToOld, _ = alignKeys(oldKeys, newKeys)
	s.moved = t
	return t
}

// tokenKeys scans text and returns a comparable key per token (kind and literal), filling starts with their offsets.
func tokenKeys(text []byte, starts *[]int) []string {
	var keys []string
	fset := token.NewFileSet()
	file := fset.AddFile("", fset.Base(), len(text))
	var sc scanner.Scanner
	sc.Init(file, text, func(token.Position, string) {}, 0)
	for {
		pos, tok, lit := sc.Scan()
		if tok == token.EOF {
			return keys
		}
		if tok == token.SEMICOLON {
			continue
		}
		if lit == "" {
			lit = tok.String()
		}
		keys = append(keys, lit)
		*starts = append(*starts, file.Offset(pos))
	}
}

// editedOffset maps an offset of the source to the edited text; deleted is true when it lies in a range an edit
// removed and the removed code was not written again elsewhere.
func (s *stage) editedOffset(o int) (n int, deleted bool) {
	delta := 0
	for _, e := range s.edits {
		switch {
		case o < e.start:
			return o + delta, false
		case o >= e.end:
			delta += len(e.text) - (e.end - e.start)
		default: // inside a replaced range: the counterpart token of what was written, else the start of it
			t := s.tokens()
			if i := tokenIndex(t.oldAbs, o); i < len(t.oldAbs) && t.oldAbs[i] >= e.start && t.oldAbs[i] < e.end && t.oldToNew[i] >= 0 {
				return t.newAbs[t.oldToNew[i]], false
			}
			return e.start + delta, e.text == ""
		}
	}
	return o + delta, false
}

// sourceOffset maps an offset of the edited text back to the source: text an edit wrote maps to the token it came
// from, else to the start of the range it replaced.
func (s *stage) sourceOffset(n int) int {
	delta := 0
	for _, e := range s.edits {
		start := e.start + delta
		end := start + len(e.text)
		switch {
		case n < start:
			return n - delta
		case n < end:
			t := s.tokens()
			if i := tokenIndex(t.newAbs, n); i < len(t.newAbs) && t.newAbs[i] >= start && t.newAbs[i] < end && t.newToOld[i] >= 0 {
				return t.oldAbs[t.newToOld[i]]
			}
			return e.start
		}
		delta += len(e.text) - (e.end - e.start)
	}
	return n - delta
}

// tokenIndex is the index of the last token starting at or before o (0 when o precedes them all).
func tokenIndex(starts []int, o int) int {
	return max(sort.SearchInts(starts, o+1)-1, 0)
}

// matched is the token of the other side of the token at or before o (the nearest earlier one when that token has
// no counterpart), and its start; ok is false when there is none.
func matched(starts []int, toOther []int, otherStarts []int, o int) (int, bool) {
	for i := tokenIndex(starts, o); i >= 0 && i < len(toOther); i-- {
		if j := toOther[i]; j >= 0 {
			return otherStarts[j], true
		}
	}
	return 0, false
}

// forward maps an offset of the source to the formatted result; ok is false when the site was removed.
func (s *stage) forward(o int) (n int, ok bool) {
	n, deleted := s.editedOffset(o)
	if deleted {
		return 0, false
	}
	if at, found := matched(s.preStarts, s.preToPost, s.postStarts, n); found {
		return at, true
	}
	return n, true
}

// backward maps an offset of the formatted result to the source.
func (s *stage) backward(n int) int {
	if at, found := matched(s.postStarts, s.postToPre, s.preStarts, n); found {
		n = at
	}
	return s.sourceOffset(n)
}

// tracker maps the offsets of the sources of a migration: sources[0] is the original file, sources[i+1] the result of
// stages[i], the last one the file as written.
type tracker struct {
	sources [][]byte
	stages  []*stage
}

func (t *tracker) approx() bool {
	for _, s := range t.stages {
		if s.approx {
			return true
		}
	}
	return false
}

func lineOf(src []byte, off int) int {
	off = min(max(off, 0), len(src))
	return bytes.Count(src[:off], []byte{'\n'}) + 1
}

// origin is the offset in the original file of the site at offset off of sources[k].
func (t *tracker) origin(k, off int) int {
	for j := k - 1; j >= 0; j-- {
		off = t.stages[j].backward(off)
	}
	return off
}

// unique keeps one item per rule and original site, the one found last (closest to the file as written), ordered
// by original position: every pass reports the review notes of all the sites it still sees.
func (t *tracker) unique(l sites) sites {
	type site struct {
		origin int
		rule   string
	}
	last := map[site]int{}
	var keys []site
	for i, it := range l.items {
		key := site{t.origin(l.sources[i], it.off), it.Rule}
		if _, seen := last[key]; !seen {
			keys = append(keys, key)
		}
		last[key] = i
	}
	sort.SliceStable(keys, func(i, j int) bool { return keys[i].origin < keys[j].origin })
	var out sites
	for _, key := range keys {
		i := last[key]
		out.add(l.items[i:i+1], l.sources[i])
	}
	return out
}

// lines gives the line of the site (offset off of sources[k]) in the original file and in the file as written;
// written is 0 when a rewrite removed the site.
func (t *tracker) lines(k, off int) (original, written int) {
	original = lineOf(t.sources[0], t.origin(k, off))
	o := off
	for j := k; j < len(t.stages); j++ {
		var ok bool
		if o, ok = t.stages[j].forward(o); !ok {
			return original, 0
		}
	}
	return original, lineOf(t.sources[len(t.stages)], o)
}

// convert fills the lines of the item lists of res: Line in the original file, NewLine in the migrated one.
func (t *tracker) convert(res *FileResult, applied, skipped, review sites) {
	fill := func(l sites) []Item {
		out := make([]Item, len(l.items))
		for i, it := range l.items {
			it.Line, it.NewLine = t.lines(l.sources[i], it.off)
			out[i] = it
		}
		return out
	}
	res.Applied, res.Skipped, res.Review = fill(applied), fill(skipped), fill(t.unique(review))
	res.approx = t.approx()
}
