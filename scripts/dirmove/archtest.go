package main

import (
	"bufio"
	"go/format"
	"os"
	"path/filepath"
	"regexp"
	"strings"
)

// pathAlt builds the "(old1|old2)" alternation (longest first) of the moves that rewrite repo paths.
// Directories starting with "_" are skipped: they are special to the go tool and appear in tables as names.
func (p *plan) pathAlt() string {
	var alts []string
	for _, m := range p.pathMoves() {
		if !m.Rm && !strings.HasPrefix(m.Old, "_") {
			alts = append(alts, regexp.QuoteMeta(m.Old))
		}
	}
	return "(" + strings.Join(alts, "|") + ")"
}

// rewriteArchtest updates the layer tables and package-keyed allowlists under internal/archtest:
// quoted package paths in the Go tests, "<file> ..." / "<package>: ..." lines in the text allowlists.
func (p *plan) rewriteArchtest() error {
	dir := filepath.Join(p.Root, "internal", "archtest")
	if _, err := os.Stat(dir); err != nil {
		return nil
	}
	lit := regexp.MustCompile(`"(\./)?` + p.pathAlt() + `((?:/[\w.-]+)*)"`)
	line := regexp.MustCompile(`(^|\| )` + p.pathAlt() + `((?:/[\w.-]+)*)([:\s]|$)`)
	total := 0
	err := p.walkArchtest(func(rel string, data []byte) error {
		var out string
		if strings.HasSuffix(rel, ".go") {
			out = p.rewriteTableLiterals(lit, string(data))
			out = p.importRewriter()(out)
			out = p.rewriteModPathConcat(out)
			out = p.forgetEntries(out)
		} else {
			out = p.rewriteAllowlistLines(line, string(data))
		}
		if out == string(data) {
			return nil
		}
		total++
		p.Out("archtest %s", rel)
		if strings.HasSuffix(rel, ".go") {
			src, err := format.Source([]byte(out))
			if err != nil {
				return err
			}
			out = string(src)
		}
		return p.writeFile(rel, []byte(out))
	})
	p.Out("archtest %d files updated", total)
	return err
}

func (p *plan) walkArchtest(fn func(rel string, data []byte) error) error {
	return p.walkFiles([]string{".go", ".txt"}, func(rel string, data []byte) error {
		if !strings.HasPrefix(rel, "internal/archtest/") {
			return nil
		}
		return fn(rel, data)
	})
}

func (p *plan) rewriteTableLiterals(re *regexp.Regexp, text string) string {
	return re.ReplaceAllStringFunc(text, func(hit string) string {
		sub := re.FindStringSubmatch(hit)
		mapped, _ := p.mapPath(sub[2] + sub[3])
		return `"` + sub[1] + mapped + `"`
	})
}

// forgetEntries drops `"<path>": N,` entries of the layer table for the forget directives.
func (p *plan) forgetEntries(text string) string {
	for _, m := range p.Moves {
		if m.Forget {
			re := regexp.MustCompile(`"` + regexp.QuoteMeta(m.Old) + `":\s*\d+,\s*`)
			text = re.ReplaceAllString(text, "")
		}
	}
	return text
}

func (p *plan) rewriteAllowlistLines(re *regexp.Regexp, text string) string {
	var out strings.Builder
	sc := bufio.NewScanner(strings.NewReader(text))
	sc.Buffer(make([]byte, 1<<20), 1<<20)
	for sc.Scan() {
		l := sc.Text()
		if !strings.HasPrefix(l, "#") {
			l = re.ReplaceAllStringFunc(l, func(hit string) string {
				sub := re.FindStringSubmatch(hit)
				mapped, _ := p.mapPath(sub[2] + sub[3])
				return sub[1] + mapped + sub[4]
			})
		}
		out.WriteString(l + "\n")
	}
	return out.String()
}

// rewriteModPathConcat rewrites `modPath + "/<old>"` expressions (the pure-package import table).
func (p *plan) rewriteModPathConcat(text string) string {
	re := regexp.MustCompile(`(modPath\s*\+\s*")/` + p.pathAlt() + `((?:/[\w.-]+)*)"`)
	return re.ReplaceAllStringFunc(text, func(hit string) string {
		sub := re.FindStringSubmatch(hit)
		mapped, _ := p.mapPath(sub[2] + sub[3])
		return sub[1] + "/" + mapped + `"`
	})
}
