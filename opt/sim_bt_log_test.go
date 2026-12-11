package opt

import (
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"
)

// A section's pairs are read back exactly as the log wrote them (core.FormatPairGroups): no symbol is rebuilt
// from a base code and a quote.
func TestParseLogFileReadsPairsAsWritten(t *testing.T) {
	text := "2024-01-01 bulk down 1m 2 pairs 2024-01-01 00:00:00-2024-01-02 00:00:00\n" +
		"【Pairs】\n(3): BTC/USDT ETH/USDT:USDT AAPL\n"
	path := filepath.Join(t.TempDir(), "out.log")
	if err := os.WriteFile(path, []byte(text), 0o600); err != nil {
		t.Fatal(err)
	}
	end := time.Date(2024, 1, 3, 0, 0, 0, 0, time.UTC).UnixMilli()
	sections, err := parseLogFile(path, end)
	if err != nil {
		t.Fatal(err)
	}
	if len(sections) != 1 || sections[0].EndMS != end {
		t.Fatalf("sections = %+v", sections)
	}
	var got []string
	for pair := range sections[0].PairMap {
		got = append(got, pair)
	}
	slices.Sort(got)
	if !slices.Equal(got, []string{"AAPL", "BTC/USDT", "ETH/USDT:USDT"}) {
		t.Fatalf("pairs = %v", got)
	}
}
