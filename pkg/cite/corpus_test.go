package cite

import (
	"encoding/json"
	"os"
	"testing"
)

type corpusCase struct {
	Name, Answer string
	Sources      []struct {
		ID   string `json:"id"`
		Data any    `json:"data"`
	}
	Exempt []string
	Expect []struct {
		Text  string
		Found bool
	}
}

type score struct{ flagTP, flagFP, flagFN, claims, seen, extra int }

// TestCorpus measures the checker on labelled answers: a positive is a number reported as unfound.
func TestCorpus(t *testing.T) {
	for _, file := range []string{"testdata/corpus.json", "testdata/heldout.json"} {
		raw, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		var cases []corpusCase
		if err := json.Unmarshal(raw, &cases); err != nil {
			t.Fatal(err)
		}
		var s score
		claimsTotal := 0
		for _, c := range cases {
			sources := make([]Source, len(c.Sources))
			for i, src := range c.Sources {
				sources[i] = Source{ID: src.ID, Data: src.Data}
			}
			marks := Check(c.Answer, sources, c.Exempt)
			used := make([]bool, len(marks))
			for _, e := range c.Expect {
				claimsTotal++
				hit := -1
				for i, m := range marks {
					if !used[i] && m.Text == e.Text {
						hit = i
						break
					}
				}
				flagged := hit >= 0 && !marks[hit].Found
				if hit >= 0 {
					used[hit] = true
					s.seen++
				}
				switch {
				case flagged && !e.Found:
					s.flagTP++
				case flagged:
					s.flagFP++
					t.Logf("%s %s: false flag %q", file, c.Name, e.Text)
				case !e.Found:
					s.flagFN++
					t.Logf("%s %s: missed %q (reported=%v)", file, c.Name, e.Text, hit >= 0)
				}
			}
			for i, m := range marks {
				if !used[i] {
					s.extra++
					if !m.Found {
						s.flagFP++
					}
					t.Logf("%s %s: unlabelled mark %q found=%v", file, c.Name, m.Text, m.Found)
				}
			}
		}
		precision := float64(s.flagTP) / float64(s.flagTP+s.flagFP)
		recall := float64(s.flagTP) / float64(s.flagTP+s.flagFN)
		t.Logf("%s: %d cases, %d claims, %d reported, %d unlabelled; unfound precision %.3f (%d/%d) recall %.3f (%d/%d)", file,
			len(cases), claimsTotal, s.seen, s.extra, precision, s.flagTP, s.flagTP+s.flagFP, recall, s.flagTP, s.flagTP+s.flagFN)
		if precision < 0.95 || recall < 0.95 {
			t.Errorf("%s: precision %.3f recall %.3f below the floor", file, precision, recall)
		}
	}
}
