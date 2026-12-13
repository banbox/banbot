package main

import (
	"path"
	"path/filepath"
	"regexp"
	"strings"
)

const projectReadme = "doc/project/README.md"

// docScope reports whether a markdown file is rewritten: always the module map (README.md section 3 of
// doc/project), with -docs every document except the frozen reviews and the external docs site.
func (p *plan) docScope(rel string) bool {
	if rel == projectReadme {
		return true
	}
	if !p.Docs || strings.HasPrefix(rel, "bandoc/") || strings.HasPrefix(rel, "doc/arch_review/") {
		return false
	}
	return rel != "doc/architecture_refactor_plan.md"
}

func (p *plan) rewriteDocs() error {
	changed := 0
	err := p.walkFiles([]string{".md"}, func(rel string, data []byte) error {
		if !p.docScope(rel) {
			return nil
		}
		text := string(data)
		var out string
		if rel == projectReadme {
			out = p.rewriteSection(text, "## 3.", "## 4.", rel)
		} else {
			out = p.rewriteMarkdown(text, rel)
		}
		if out == text {
			return nil
		}
		changed++
		p.Out("doc    %s", rel)
		return p.writeFile(rel, []byte(out))
	})
	p.Out("docs   %d markdown files updated", changed)
	return err
}

// rewriteSection rewrites only the part of text between two heading prefixes.
func (p *plan) rewriteSection(text, from, to, rel string) string {
	i := strings.Index(text, "\n"+from)
	j := strings.Index(text, "\n"+to)
	if i < 0 || j < i {
		return text
	}
	return text[:i] + p.rewriteMarkdown(text[i:j], rel) + text[j:]
}

// rewriteMarkdown rewrites import paths, package paths inside code spans and relative links.
func (p *plan) rewriteMarkdown(text, rel string) string {
	text = p.importRewriter()(text)
	span := regexp.MustCompile("`([^`\n]+)`")
	text = span.ReplaceAllStringFunc(text, func(s string) string {
		return "`" + p.rewriteSpan(s[1:len(s)-1]) + "`"
	})
	link := regexp.MustCompile(`\]\(([^)#\s]+)((?:#[^)]*)?)\)`)
	return link.ReplaceAllStringFunc(text, func(s string) string {
		sub := link.FindStringSubmatch(s)
		return "](" + p.rewriteLink(sub[1], rel) + sub[2] + ")"
	})
}

// rewriteSpan maps every whitespace-separated path token of a code span ("calendar/ rule/profile/").
func (p *plan) rewriteSpan(span string) string {
	tok := regexp.MustCompile(`^([A-Za-z_][\w.-]*(?:/[\w.-]+)*)(/?)([,;:)]*)$`)
	parts := strings.Split(span, " ")
	for i, t := range parts {
		sub := tok.FindStringSubmatch(t)
		if sub == nil || !strings.Contains(t, "/") { // a bare word in a span is prose, not a path
			continue
		}
		if mapped, ok := p.mapPath(sub[1]); ok {
			parts[i] = mapped + sub[2] + sub[3]
		}
	}
	return strings.Join(parts, " ")
}

// rewriteLink maps a relative link. After the moves ran, a link that still resolves is left alone; a broken
// one is retried relative to the file's pre-move directory (moved READMEs) and re-relativised.
func (p *plan) rewriteLink(target, rel string) string {
	if strings.Contains(target, "://") || strings.HasPrefix(target, "/") || strings.HasPrefix(target, "mailto:") {
		return target
	}
	dir := path.Dir(rel)
	for _, base := range []string{dir, p.originDir(dir)} {
		abs := path.Clean(path.Join(base, target))
		mapped, ok := p.mapPath(abs)
		if !ok || !p.DryRun && p.exists(abs) {
			continue
		}
		if p.DryRun || p.exists(mapped) {
			r, err := filepath.Rel(dir, mapped)
			if err != nil {
				return target
			}
			r = filepath.ToSlash(r)
			if strings.HasSuffix(target, "/") {
				r += "/"
			}
			return r
		}
	}
	return target
}

// originDir is the directory a (possibly moved) directory had before the moves.
func (p *plan) originDir(dir string) string {
	for _, m := range p.pathMoves() {
		if dir == m.New || strings.HasPrefix(dir, m.New+"/") {
			return m.Old + dir[len(m.New):]
		}
	}
	return dir
}
