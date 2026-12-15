package migrate

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// lineText is the text of the 1-based line of src.
func lineText(src []byte, line int) string {
	lines := strings.Split(string(src), "\n")
	if line < 1 || line > len(lines) {
		return ""
	}
	return lines[line-1]
}

// Every site is reported in the coordinates of the original file (Line) and of the migrated file (NewLine): the
// line of an outside-stable-set site names the referenced symbol in BOTH files, over every sample and corpus file,
// and no rewrite step falls back to approximate lines.
func TestSiteLinesNameTheSameCodeBeforeAndAfter(t *testing.T) {
	var files []corpusFile
	for _, dir := range sampleDirs {
		paths, _ := filepath.Glob(filepath.Join("testdata/old", dir, "*.go.txt"))
		for _, p := range paths {
			src, err := os.ReadFile(p)
			if err != nil {
				t.Fatal(err)
			}
			files = append(files, corpusFile{Name: dir + "/" + strings.TrimSuffix(filepath.Base(p), ".txt"), Src: src})
		}
	}
	files = append(files, loadCorpus(t)...)
	checked, moved := 0, 0
	for _, f := range files {
		out, res, err := MigrateSource(filepath.Base(f.Name), f.Src)
		if err != nil {
			continue // a corpus file that does not parse is reported by the corpus test
		}
		if res.approx {
			t.Errorf("%s: a rewrite step could not be mapped token by token", f.Name)
		}
		for _, it := range append(append([]Item{}, res.Skipped...), res.Review...) {
			if it.Line < 1 || it.Line > strings.Count(string(f.Src), "\n")+1 {
				t.Errorf("%s: %s line %d is outside the original file", f.Name, it.Rule, it.Line)
			}
			if !res.Changed && it.NewLine != it.Line {
				t.Errorf("%s: %s unchanged file but line %d, new_line %d", f.Name, it.Rule, it.Line, it.NewLine)
			}
			if it.Rule != RuleOutsideSet {
				continue
			}
			// the qualifier of the symbol may change with the rewrite (utils.X becomes corr.X): the name is what stays
			symbol, _, _ := strings.Cut(it.Reason, " ")
			symbol = symbol[strings.LastIndex(symbol, "."):]
			if !strings.Contains(lineText(f.Src, it.Line), symbol) {
				t.Errorf("%s: line %d of the original does not name %s: %q", f.Name, it.Line, symbol, lineText(f.Src, it.Line))
			}
			if it.NewLine == 0 || !strings.Contains(lineText(out, it.NewLine), symbol) {
				t.Errorf("%s: new_line %d of the migrated file does not name %s: %q", f.Name, it.NewLine, symbol, lineText(out, it.NewLine))
			}
			checked++
			if it.Line != it.NewLine {
				moved++
			}
		}
	}
	if checked < 12 || moved < 5 {
		t.Fatalf("only %d outside-stable-set sites checked, %d at another line after the rewrite", checked, moved)
	}
}

// A rewrite that changes the number of lines above a site shifts the new coordinate and not the original one: the
// websocket sample moves the handler bodies, so the skipped site keeps its original line while the migrated file
// has it elsewhere.
func TestSiteLineShiftsWithRewritesAboveIt(t *testing.T) {
	src, err := os.ReadFile("testdata/old/ma/ta_undo.go.txt")
	if err != nil {
		t.Fatal(err)
	}
	out, res, err := MigrateSource("ta_undo.go", src)
	if err != nil {
		t.Fatal(err)
	}
	var site *Item
	for i := range res.Skipped {
		if strings.HasPrefix(res.Skipped[i].Reason, "btime.UTCStamp") {
			site = &res.Skipped[i]
		}
	}
	if site == nil {
		t.Fatalf("no UTCStamp site: %+v", res.Skipped)
	}
	// the handler literal moves 46 lines down and gains lines above the site
	if site.Line != 36 || site.NewLine != 38 || !strings.Contains(lineText(src, 36), "btime.UTCStamp(), k.Open") || !strings.Contains(lineText(out, 38), "TmpEnv(btime.UTCStamp(), k.Open") {
		t.Fatalf("site lines = %d / %d: %q / %q", site.Line, site.NewLine, lineText(src, site.Line), lineText(out, site.NewLine))
	}
	// the rewrite itself: an applied rule has a line in the original and, unless it removed the code, in the output
	removed := 0
	for _, it := range res.Applied {
		if it.NewLine == 0 {
			removed++
		}
	}
	if removed == 0 {
		t.Fatal("no applied rewrite removed its site although the handler literal moved")
	}
}
