package kb

import (
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"unicode"
)

// Markdown that exists in English only. Everything else needs a Chinese counterpart.
var englishOnly = []string{
	"skills/banbot-live-ops", "skills/banbot-migrate-strategy", "skills/banbot-optimize", "skills/banbot-research",
	"skills/banbot-script-ops", "skills/banbot-script-write",
	"../research/strategy-research/references/report-template",
}

// cnToEn rewrites the references that legitimately differ by language: paired repository files and the flag that
// asks for Chinese. Nothing else in code spans or link targets may differ.
var cnToEn = strings.NewReplacer(
	"kb/kb_ts_cn.md", "kb/kb_ts_en.md",
	"bandoc/zh-CN/", "bandoc/en-US/",
	" --lang cn", "",
)

type skillPair struct{ en, cn string }

// skillPairs lists the two language files of every skill document. kb/skills uses <name>_en.md and <name>_cn.md,
// the strategy research skill <name>.md (English) and <name>_cn.md.
func skillPairs(t *testing.T) map[string]skillPair {
	t.Helper()
	pairs := map[string]skillPair{}
	for _, tree := range []struct{ root, enSuffix string }{{"skills", "_en.md"}, {"../research/strategy-research", ".md"}} {
		err := filepath.WalkDir(tree.root, func(file string, entry fs.DirEntry, err error) error {
			if err != nil || entry.IsDir() || filepath.Ext(file) != ".md" {
				return err
			}
			file = filepath.ToSlash(file)
			id, cn := strings.CutSuffix(file, "_cn.md")
			ok := true
			if !cn {
				id, ok = strings.CutSuffix(file, tree.enSuffix)
			}
			if !ok {
				t.Errorf("%s has no language suffix", file)
				return nil
			}
			pair := pairs[id]
			if cn {
				pair.cn = file
			} else {
				pair.en = file
			}
			pairs[id] = pair
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	return pairs
}

var (
	heading  = regexp.MustCompile(`^(#{1,6}) +(.*)$`)
	codeSpan = regexp.MustCompile("`[^`]+`")
	mdLink   = regexp.MustCompile(`\]\(([^)]+)\)`)
)

type skillShape struct {
	front    string
	headings []string // levels, in order
	anchors  []string
	fences   [][]string
	spans    []string // inline code
	links    []string // targets as written
}

func readShape(t *testing.T, file string) skillShape {
	t.Helper()
	data, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	var shape skillShape
	text := string(data)
	if rest, ok := strings.CutPrefix(text, "---\n"); ok {
		shape.front, text, ok = strings.Cut(rest, "\n---\n")
		if !ok {
			t.Fatalf("%s: unterminated front matter", file)
		}
	}
	var fence []string
	for _, line := range strings.Split(text, "\n") {
		if strings.HasPrefix(strings.TrimSpace(line), "```") {
			if fence == nil {
				fence = []string{line}
			} else {
				shape.fences = append(shape.fences, append(fence, line))
				fence = nil
			}
			continue
		}
		if fence != nil {
			fence = append(fence, line)
			continue
		}
		if m := heading.FindStringSubmatch(line); m != nil {
			shape.headings = append(shape.headings, m[1])
			shape.anchors = append(shape.anchors, slug(m[2]))
		}
		for _, span := range codeSpan.FindAllString(line, -1) {
			shape.spans = append(shape.spans, span)
		}
		for _, m := range mdLink.FindAllStringSubmatch(line, -1) {
			shape.links = append(shape.links, m[1])
		}
	}
	return shape
}

// slug is the anchor a Markdown renderer gives a heading.
func slug(title string) string {
	return strings.Map(func(r rune) rune {
		switch {
		case r == ' ':
			return '-'
		case r == '-' || r == '_' || unicode.IsLetter(r) || unicode.IsDigit(r):
			return unicode.ToLower(r)
		}
		return -1
	}, title)
}

func hasHan(s string) bool {
	return strings.ContainsFunc(s, func(r rune) bool { return unicode.Is(unicode.Han, r) })
}

// sameCode compares two fenced blocks line by line. Only lines that carry Chinese text (comments, example prose)
// may differ, and their English counterparts must carry none.
func sameCode(en, cn []string) bool {
	return slices.EqualFunc(en, cn, func(e, c string) bool { return !hasHan(e) && (e == c || hasHan(c)) })
}

func TestSkillLanguagesAgree(t *testing.T) {
	pairs := skillPairs(t)
	for _, id := range englishOnly {
		if pair := pairs[id]; pair.en == "" || pair.cn != "" {
			t.Errorf("%s is listed as English only: %+v", id, pair)
		}
	}
	for id, pair := range pairs {
		if pair.en == "" {
			t.Errorf("%s has no English version", id)
			continue
		}
		if pair.cn == "" {
			if !slices.Contains(englishOnly, id) {
				t.Errorf("%s has no Chinese version", id)
			}
			continue
		}
		en, cn := readShape(t, pair.en), readShape(t, pair.cn)
		if en.front != cn.front {
			t.Errorf("%s: front matter differs", id)
		}
		if !slices.Equal(en.headings, cn.headings) {
			t.Errorf("%s: headings en %v, cn %v", id, en.headings, cn.headings)
		}
		if !slices.EqualFunc(en.fences, cn.fences, sameCode) {
			t.Errorf("%s: fenced code blocks differ", id)
		}
		// A Chinese span with Chinese text in it (a placeholder, an example reason) pairs with any English one.
		for i := range cn.spans {
			cn.spans[i] = cnToEn.Replace(cn.spans[i])
		}
		plain := slices.DeleteFunc(slices.Clone(cn.spans), hasHan)
		onlyEn, onlyCn := missing(en.spans, plain), missing(plain, en.spans)
		if len(onlyCn) > 0 || len(onlyEn) != len(cn.spans)-len(plain) || slices.ContainsFunc(en.spans, hasHan) {
			t.Errorf("%s: inline code differs: only en %v, only cn %v", id, onlyEn, onlyCn)
		}
		file := func(link string) string { target, _, _ := strings.Cut(link, "#"); return target }
		if !slices.EqualFunc(en.links, cn.links, func(e, c string) bool { return file(e) == file(cnToEn.Replace(c)) }) {
			t.Errorf("%s: link targets en %v, cn %v", id, en.links, cn.links)
		}
	}
}

// Anchors are translated with their headings, so each language must link to its own.
func TestSkillAnchorsResolve(t *testing.T) {
	for _, pair := range skillPairs(t) {
		for lang, file := range map[string]string{"en": pair.en, "cn": pair.cn} {
			if file == "" {
				continue
			}
			for _, link := range readShape(t, file).links {
				target, anchor, ok := strings.Cut(link, "#")
				if !ok || strings.Contains(target, "://") {
					continue
				}
				if target == "" {
					target = path.Base(file)
				}
				if lang == "cn" && !strings.HasSuffix(target, "_cn.md") {
					target = strings.TrimSuffix(target, ".md") + "_cn.md"
				}
				if anchors := readShape(t, path.Join(path.Dir(file), target)).anchors; !slices.Contains(anchors, anchor) {
					t.Errorf("%s: %s does not match a heading", file, link)
				}
			}
		}
	}
}

// missing returns the elements of a that b lacks, counting repeats.
func missing(a, b []string) (out []string) {
	left := slices.Clone(b)
	for _, s := range a {
		if i := slices.Index(left, s); i >= 0 {
			left = slices.Delete(left, i, i+1)
		} else {
			out = append(out, s)
		}
	}
	return out
}
