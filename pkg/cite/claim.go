package cite

import (
	"math"
	"regexp"
	"slices"
	"strings"
)

type kind uint8

const (
	plain kind = iota // not a claim; kept as an operand of stated calculations
	weak              // reported only when found: it is often a year, a period or a count
	firm
)

// number is a literal of the answer with its matching tolerance.
type number struct {
	lit
	start, end int // byte offsets
	kind       kind
	mag        float64 // magnitude with the scale applied, percent kept in percent units
	tol        float64
}

func (n *number) exactTol() float64 { return math.Abs(n.mag) * 1e-9 }

var (
	// spans holding no claims: inline code, URLs, link targets and HTML
	maskRe = regexp.MustCompile("``[^\n]*?``|`[^`\n]*`|\\]\\([^)\n]*\\)|(?:https?|ftp|file)://[^\\s)）\\]\"'<>，。]+|www\\.[^\\s)）]+|<!--[\\s\\S]*?-->|</?[a-zA-Z][^<>\n]*>|(?m)^ {0,3}\\[[^\\]\n]+\\]:.*$")
	dateRe = regexp.MustCompile(`(?i)` +
		`\d{4}([-/.])(?:0?[1-9]|1[0-2])[-/.](?:3[01]|[12]\d|0?[1-9])(?:[T ]\d{1,2}(?::\d{2}){1,2}(?:\.\d+)?(?:Z|[+-]\d{2}:?\d{2})?)?` +
		`|\b(?:19|20)\d{2}[-/](?:0[1-9]|1[0-2])\b` +
		`|\d{1,2}/\d{1,2}/\d{4}` +
		`|\d{1,4}\s*年(?:\s*\d{1,2}\s*月)?(?:\s*\d{1,2}\s*[日号])?` +
		`|\d{1,2}\s*月(?:份|\s*\d{1,2}\s*[日号])?|\d{1,2}\s*日` +
		`|\d{1,2}:\d{2}(?::\d{2}(?:\.\d+)?)?` +
		`|\b(?:jan|feb|mar|apr|may|jun|jul|aug|sep|sept|oct|nov|dec)(?:uary|ruary|ch|il|e|y|ust|ember|ober)?\b\.?\s+\d{1,4}(?:st|nd|rd|th)?(?:,?\s+\d{4})?` +
		`|\d{1,2}(?:st|nd|rd|th)?\s+(?:jan|feb|mar|apr|jun|jul|aug|sep|sept|oct|nov|dec)[a-z]*\b(?:,?\s+\d{4})?`)
)

// mask blanks everything that holds no claims, keeping byte offsets.
func mask(s string) string {
	b := []byte(s)
	maskFences(b)
	for _, re := range []*regexp.Regexp{maskRe, dateRe} {
		for _, m := range re.FindAllIndex(b, -1) {
			blank(b, m[0], m[1])
		}
	}
	return string(b)
}

func blank(b []byte, from, to int) {
	for i := from; i < to; i++ {
		if b[i] != '\n' {
			b[i] = '|' // a neutral separator, so that neighbours do not become a range or a calculation
		}
	}
}

// maskFences blanks fenced code blocks; an unclosed fence runs to the end.
func maskFences(b []byte) {
	fence := ""
	for from := 0; from < len(b); {
		to := from
		for to < len(b) && b[to] != '\n' {
			to++
		}
		line := strings.TrimLeft(string(b[from:min(to, from+64)]), " \t>")
		switch {
		case fence == "" && (strings.HasPrefix(line, "```") || strings.HasPrefix(line, "~~~")):
			fence = line[:3]
			blank(b, from, to)
		case fence != "":
			if strings.HasPrefix(line, fence) {
				fence = ""
			}
			blank(b, from, to)
		}
		from = to + 1
	}
}

// claims lists the literals of the answer.
func claims(answer string) []number {
	t := decode(mask(answer))
	var out []number
	count := 0
	for i := 0; i < len(t.r); {
		if !isDigit(t.r[i]) {
			i++
			continue
		}
		l, next, ok := lex(t, i)
		i = next
		if !ok {
			// swallow the rest of the identifier
			for i < len(t.r) && (isDigit(t.r[i]) || isLetter(t.r[i]) || t.r[i] == '.' && isDigit(t.at(i+1))) {
				i++
			}
			continue
		}
		if !l.pct && inPercentColumn(t, l) {
			l.pct = true
		}
		n := number{lit: l, start: t.off[l.from], end: t.off[l.to], kind: classify(t, l)}
		if n.kind != plain {
			if count++; count > maxClaims {
				break
			}
		}
		out = append(out, n)
	}
	inheritRange(t, out)
	for i := range out {
		out[i].measure(t)
	}
	return out
}

// maxLine bounds the look-back for a table header.
const maxLine = 1000

// inPercentColumn reports a number whose unit is written apart from it: "胜率(%) 48.6", or a table cell under a
// header holding a percent sign.
func inPercentColumn(t text, l lit) bool {
	if l.scale != 1 || l.currency || l.unit {
		return false
	}
	start, ok := lineStart(t, l.from)
	if !ok {
		return false
	}
	head := strings.TrimRight(string(t.r[max(start, l.from-6):l.from]), " \t:：*")
	if strings.HasSuffix(head, "(%)") || strings.HasSuffix(head, "（%）") {
		return true
	}
	if t.at(skipBlank(t, start)) != '|' {
		return false
	}
	column := strings.Count(string(t.r[start:l.from]), "|")
	// walk up to the header row; long tables are not searched past the bound
	for rows := 0; start > 0 && rows < 200; rows++ {
		prev, ok := lineStart(t, start-1)
		if !ok || t.at(skipBlank(t, prev)) != '|' {
			break
		}
		start = prev
	}
	end := start
	for end < len(t.r) && end-start < maxLine && t.r[end] != '\n' {
		end++
	}
	cells := strings.Split(string(t.r[start:end]), "|")
	return column < len(cells) && strings.Contains(cells[column], "%")
}

// lineStart returns the start of the line holding i, or false when it lies further back than maxLine.
func lineStart(t text, i int) (int, bool) {
	for low := i - maxLine; i > 0 && t.r[i-1] != '\n'; i-- {
		if i <= low {
			return 0, false
		}
	}
	return i, true
}

func skipBlank(t text, i int) int {
	for isBlank(t.at(i)) || t.at(i) == '>' {
		i++
	}
	return i
}

// classify decides whether a literal is a quantitative claim.
func classify(t text, l lit) kind {
	if labelled(t, l) || numbering(t, l) {
		return plain
	}
	quantity := l.pct || l.permille || l.scale != 1
	if l.decimals > 0 || l.sci || quantity {
		return firm
	}
	// bare integers
	if l.val >= 1e9 && !l.grouped && !l.currency {
		return plain // timestamps and IDs
	}
	if l.val < 100 && !l.grouped {
		return plain
	}
	if !l.grouped && !l.currency && l.sign == 0 && (l.val >= 1900 && l.val <= 2100 || dateLike(l.val)) {
		return weak
	}
	if !l.currency && (countWord(t, l.to) || paramWord(t, l.from)) {
		return weak
	}
	return firm
}

// dateLike reports an 8-digit integer that reads as YYYYMMDD.
func dateLike(v float64) bool {
	n := int64(v)
	y, m, d := n/10000, n/100%100, n%100
	return y >= 1970 && y <= 2100 && m >= 1 && m <= 12 && d >= 1 && d <= 31
}

// before returns up to 24 runes preceding i on the same line, lowercased, without trailing blanks, colons,
// equals signs and markdown emphasis.
func before(t text, i int) string {
	k := i
	for k > 0 && i-k < 24 && t.r[k-1] != '\n' {
		k--
	}
	s := strings.ToLower(string(t.r[k:i]))
	return strings.TrimRight(s, " \t:：=*#_(（\u3000")
}

// endsWith reports whether s ends with one of the words; an ASCII word must not be the tail of a longer one.
func endsWith(s string, words []string) bool {
	for _, w := range words {
		if !strings.HasSuffix(s, w) {
			continue
		}
		rest := s[:len(s)-len(w)]
		if w[0] < 0x80 && isLetter(rune(w[0])) && rest != "" && isLetter(rune(rest[len(rest)-1])) {
			continue
		}
		return true
	}
	return false
}

func after(t text, i int) string {
	k := i
	for k < len(t.r) && k-i < 16 && t.r[k] != '\n' {
		k++
	}
	return strings.TrimLeft(strings.ToLower(string(t.r[i:k])), " \t*_　")
}

func startsWith(s string, words []string) bool {
	for _, w := range words {
		if rest, ok := strings.CutPrefix(s, w); ok {
			if w[0] >= 0x80 || rest == "" || !isLetter(rune(rest[0])) {
				return true
			}
		}
	}
	return false
}

// labelled reports numbers that name something: IDs, ordinals, sections, versions, ports, status codes.
func labelled(t text, l lit) bool {
	if t.at(l.from-1) == '#' || t.at(l.from-1) == '§' || t.at(l.from-1) == '第' {
		return true
	}
	if l.pct || l.currency || l.scale != 1 {
		return false
	}
	return endsWith(before(t, l.from), []string{"§", "第", "no.", "id", "uid", "pid", "编号", "订单号", "单号", "任务号", "任务",
		"账号", "uuid", "order", "task", "issue", "section", "chapter", "figure", "fig.", "step", "version", "ver",
		"版本", "python", "golang", "go", "port", "端口", "http", "status code", "error code", "错误码", "状态码",
		"sharpe ratio >", "pr"}) || startsWith(after(t, l.to), []string{"节", "章", "号单", "st ", "nd ", "rd ", "th "})
}

// numbering reports list markers and heading numbers.
func numbering(t text, l lit) bool {
	if l.pct || l.currency || l.scale != 1 || l.sign != 0 {
		return false
	}
	k := l.from - 1
	heading := false
	for ; k >= 0 && t.r[k] != '\n'; k-- {
		c := t.r[k]
		if c == '#' {
			heading = true
		} else if !isBlank(c) && c != '>' && c != '*' && c != '-' && c != '+' {
			return false
		}
	}
	c, d := t.at(l.to), t.at(l.to+1)
	marker := c == '、' || c == '）' || (c == '.' || c == ')') && (d == 0 || d == '\n' || isBlank(d) || d == '*')
	if heading {
		return marker || c == 0 || c == '\n' || isBlank(c)
	}
	return marker && l.decimals == 0
}

// countWord reports an integer followed by a unit of time or of bars: a window rather than a result.
func countWord(t text, i int) bool {
	return startsWith(after(t, i), []string{"天", "日", "小时", "分钟", "秒", "周", "根", "期", "day", "days", "d", "hour", "hours",
		"minutes", "seconds", "weeks", "months", "years", "bar", "bars", "candle", "candles", "period", "periods", "-day",
		"-period", "-bar", "ms", "均线"})
}

// paramWord reports an integer introduced as a window or a setting.
func paramWord(t text, i int) bool {
	return endsWith(before(t, i), []string{"ma", "ema", "sma", "rsi", "atr", "macd", "period", "window", "length", "lookback",
		"周期", "窗口", "参数", "均线", "top", "前", "最近", "过去", "last", "past", "first", "limit", "上限"})
}

// inheritRange gives the left end of a range the unit of the right end: "10-20%", "100~200万".
func inheritRange(t text, ns []number) {
	for i := len(ns) - 1; i > 0; i-- {
		a, b := &ns[i-1], &ns[i]
		if a.pct || a.permille || a.scale != 1 || !(b.pct || b.permille || b.scale != 1) || b.from < a.to {
			continue
		}
		sep := strings.TrimSpace(string(t.r[a.to:b.from]))
		dash := sep == "-" || sep == "~" || sep == "–" || sep == "—" || sep == "～"
		word := sep == "至" || sep == "到" || sep == "to"
		if !dash && !(word && (b.pct || b.permille)) || b.scale != 1 && a.val > b.val {
			continue
		}
		a.pct, a.permille, a.scale = b.pct, b.permille, b.scale
		if a.kind == plain && !labelled(t, a.lit) {
			a.kind = firm
		}
	}
}

// measure sets the magnitude and the tolerance from the precision the number is written with.
func (n *number) measure(t text) {
	n.mag = n.val * n.scale
	place := math.Pow10(n.exp - n.decimals)
	// "about 12,300" is rounded to the hundreds; without such a word an integer is exact to the unit
	if n.decimals == 0 && !n.sci && n.zeros > 0 &&
		endsWith(before(t, n.from), []string{"约", "大约", "大概", "近", "将近", "超过", "逾", "about", "around", "approximately", "roughly", "nearly", "over", "~", "≈"}) {
		place = math.Pow10(min(n.zeros, int(math.Log10(math.Max(n.val, 1)))))
	}
	n.tol = place*n.scale*0.5 + math.Abs(n.mag)*1e-9
}

// sortedHas reports whether s holds a value within tol of x.
func sortedHas(s []float64, x, tol float64) bool {
	i, _ := slices.BinarySearch(s, x-tol)
	return i < len(s) && s[i] <= x+tol
}
