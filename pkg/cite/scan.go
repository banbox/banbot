package cite

import (
	"math"
	"strconv"
	"strings"
	"unicode/utf8"
)

// text is a string decoded to runes with full-width digits and signs folded to ASCII.
type text struct {
	r    []rune
	off  []int // off[i] is the byte offset of r[i]; off[len(r)] is len(s)
	wide []bool
}

func decode(s string) text {
	n := utf8.RuneCountInString(s)
	t := text{r: make([]rune, 0, n), off: make([]int, 0, n+1), wide: make([]bool, 0, n)}
	for i, c := range s {
		wide := false
		switch {
		case c >= '０' && c <= '９':
			c, wide = c-'０'+'0', true
		case c == '％':
			c = '%'
		case c == '．':
			c = '.'
		case c == '＋':
			c = '+'
		case c == '－' || c == '−':
			c = '-'
		}
		t.r = append(t.r, c)
		t.off = append(t.off, i)
		t.wide = append(t.wide, wide)
	}
	t.off = append(t.off, len(s))
	return t
}

func (t text) at(i int) rune {
	if i < 0 || i >= len(t.r) {
		return 0
	}
	return t.r[i]
}

// hasAt reports whether the ASCII-case-insensitive word w starts at rune i.
func (t text) hasAt(i int, w string) bool {
	for _, c := range w {
		if lower(t.at(i)) != c {
			return false
		}
		i++
	}
	return true
}

func lower(c rune) rune {
	if c >= 'A' && c <= 'Z' {
		return c + 'a' - 'A'
	}
	return c
}

func isDigit(c rune) bool  { return c >= '0' && c <= '9' }
func isLetter(c rune) bool { c = lower(c); return c >= 'a' && c <= 'z' }
func isBlank(c rune) bool  { return c == ' ' || c == '\t' || c == '\u00a0' || c == '\u3000' }

// lit is a numeric literal as written.
type lit struct {
	from, to       int // rune range including sign and suffix
	body, bodyEnd  int // rune range of the digits
	val            float64
	decimals       int
	exp            int     // decimal exponent of scientific notation
	scale          float64 // k, M, B, 万, 亿 ...
	pct, permille  bool
	sign           int // -1, 0 (not written), +1
	grouped, sci   bool
	currency, unit bool
	zeros          int // trailing zeros of an integer
}

// lex reads the literal whose first digit is at i and returns it with the index to continue from. ok is false
// for digit runs that are not numbers: parts of identifiers and dotted versions.
func lex(t text, i int) (l lit, next int, ok bool) {
	l = lit{body: i, from: i, scale: 1}
	var b strings.Builder
	j := digits(t, i, &b)
	// thousands separators: a group of 1-3 digits followed by ",ddd" groups
	if j-i <= 3 {
		for sep := t.at(j); (sep == ',' || sep == '，' && t.wide[j-1]) && isDigit(t.at(j+1)) && isDigit(t.at(j+2)) &&
			isDigit(t.at(j+3)) && !isDigit(t.at(j+4)); sep = t.at(j) {
			j = digits(t, j+1, &b)
			l.grouped = true
		}
	}
	intEnd := b.Len()
	dots := 0
	for t.at(j) == '.' && isDigit(t.at(j+1)) {
		dots++
		b.WriteByte('.')
		start := b.Len()
		j = digits(t, j+1, &b)
		l.decimals = b.Len() - start
	}
	if dots > 1 || b.Len() > 40 {
		return l, j, false
	}
	mantissa := b.String()
	if dots == 0 {
		l.zeros = intEnd - len(strings.TrimRight(mantissa, "0"))
	}
	j = exponent(t, j, &l)
	v, err := strconv.ParseFloat(mantissa, 64)
	if err != nil {
		return l, j, false
	}
	l.val, l.bodyEnd = v*math.Pow10(l.exp), j
	if !prefix(t, &l) {
		return l, j, false
	}
	j, ok = suffix(t, j, &l)
	l.to = j
	return l, j, ok
}

func digits(t text, i int, b *strings.Builder) int {
	for isDigit(t.at(i)) {
		if b.Len() <= 40 {
			b.WriteRune(t.at(i))
		}
		i++
	}
	return i
}

// exponent reads "e-5", "×10^-5" or "x10⁻⁵" after a mantissa.
func exponent(t text, j int, l *lit) int {
	k := j
	switch {
	case lower(t.at(k)) == 'e':
		k++
	default:
		for isBlank(t.at(k)) {
			k++
		}
		if c := t.at(k); c != '×' && c != 'x' && c != '*' {
			return j
		}
		for k++; isBlank(t.at(k)); k++ {
		}
		if !t.hasAt(k, "10^") {
			return j
		}
		k += 3
	}
	sign := 1
	if c := t.at(k); c == '+' || c == '-' {
		if c == '-' {
			sign = -1
		}
		k++
	}
	n, start := 0, k
	for ; isDigit(t.at(k)) && k-start < 3; k++ {
		n = n*10 + int(t.at(k)-'0')
	}
	if k == start || isLetter(t.at(k)) || isDigit(t.at(k)) || n > 300 {
		return j
	}
	l.exp, l.sci = sign*n, true
	return k
}

// prefix reads the sign and currency symbol before the digits. It reports false when the digits belong to an
// identifier ("EMA200", "v1.2", "4d9b").
func prefix(t text, l *lit) bool {
	k := l.body - 1
	if c := t.at(k); c == '$' || c == '¥' || c == '￥' || c == '€' || c == '£' {
		l.currency = true
		k--
	}
	if c := t.at(k); c == '+' || c == '-' {
		// a dash after a number, a unit or a letter separates a range or a name
		if p := t.at(k - 1); !isDigit(p) && !isLetter(p) && p != '%' && p != '.' && p != '_' && p != c && p != '万' && p != '亿' {
			l.sign = 1
			if c == '-' {
				l.sign = -1
			}
			l.from = k
		} else {
			return !isLetter(p) && p != '_' && p != '.' // the second end of a range
		}
		k--
	}
	if c := t.at(k); c == '$' || c == '¥' || c == '￥' {
		l.currency = true
		k--
	}
	c := t.at(k)
	return l.sign != 0 || l.currency || !(isLetter(c) || c == '_' || c == '.' || isDigit(c))
}

type scaleWord struct {
	word  string
	scale float64
}

// cjkScales is ordered longest first.
func cjkScales() []scaleWord {
	return []scaleWord{{"万亿", 1e12}, {"千万", 1e7}, {"百万", 1e6}, {"万", 1e4}, {"亿", 1e8}}
}

func wordScales() []scaleWord {
	return []scaleWord{{"thousand", 1e3}, {"million", 1e6}, {"billion", 1e9}, {"trillion", 1e12}, {"mn", 1e6}, {"bn", 1e9}}
}

// suffix reads the percent sign, scale and unit after the digits. It reports false for digits glued to
// letters that are neither ("15m", "4h", "1st", "1000PEPE").
func suffix(t text, j int, l *lit) (int, bool) {
	switch t.at(j) {
	case '%':
		l.pct = true
		return j + 1, true
	case '‰':
		l.permille = true
		return j + 1, true
	}
	j = scaleSuffix(t, j, l)
	if !isLetter(t.at(j)) && t.at(j) != '_' {
		return j, true
	}
	k := j
	for isLetter(t.at(k)) {
		k++
	}
	if t.at(k) == '_' || isDigit(t.at(k)) {
		return j, false
	}
	var w strings.Builder
	for _, c := range t.r[j:k] {
		w.WriteRune(lower(c))
	}
	switch w.String() {
	case "usdt", "usdc", "usd", "busd", "btc", "eth", "bnb", "cny", "u":
		l.currency = true
	case "x", "bps", "bp", "pct", "percent", "pp":
		l.unit = true
		l.pct = l.pct || w.String() == "pct" || w.String() == "percent" || w.String() == "pp"
	default:
		return j, false
	}
	return j, true
}

func scaleSuffix(t text, j int, l *lit) int {
	switch c := t.at(j); c {
	case 'k', 'K', 'M', 'B':
		if !isLetter(t.at(j+1)) || t.hasAt(j+1, "usd") {
			l.scale = map[rune]float64{'k': 1e3, 'K': 1e3, 'M': 1e6, 'B': 1e9}[c]
			return j + 1
		}
		return j
	}
	k := j
	if isBlank(t.at(k)) {
		k++
	}
	for _, s := range cjkScales() {
		if t.hasAt(k, s.word) {
			l.scale = s.scale
			return k + utf8.RuneCountInString(s.word)
		}
	}
	for _, s := range wordScales() {
		if t.hasAt(k, s.word) && !isLetter(t.at(k+len(s.word))) {
			l.scale = s.scale
			return k + len(s.word)
		}
	}
	return j
}
