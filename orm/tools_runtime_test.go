package orm

import (
	"context"
	"strings"
	"testing"

	"github.com/banbox/banbot/config"
)

func TestImportDataWithDepsRequiresKlineOptionsBeforeFilesOrDatabase(t *testing.T) {
	err := ImportDataWithDeps(t.TempDir(), 1, KDataTransferDeps{
		Context: context.Background(), Storage: &Storage{}, Symbols: NewCatalog(),
	}, nil)
	if err == nil || !strings.Contains(err.Error(), "kline runtime options are required") {
		t.Fatalf("ImportDataWithDeps error = %v, want required kline options", err)
	}
}

func TestGenExportKlinesUsesExplicitAllIdentityCatalog(t *testing.T) {
	symbols := NewCatalog()
	if err := symbols.SetInstruments([]*Instrument{
		{ID: 1, Scope: "first", Kind: KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"},
		{ID: 2, Scope: "second", Kind: KindPerp, Symbol: "BTC/USDT:USDT", Base: "BTC", Quote: "USDT", Settle: "USDT"},
	}); err != nil {
		t.Fatal(err)
	}
	jobs, _, err := genExportKlines(symbols, []*config.MarketTFSymbolsRange{{
		MarketSymbolsRange: &config.MarketSymbolsRange{MarketRange: &config.MarketRange{
			Venue: "second", Market: KindPerp, TimeRange: "1700000000000-1700003600000",
		}, Symbols: []string{"BTC/USDT:USDT"}}, TimeFrames: []string{"1h"},
	}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(jobs) != 1 || jobs[0].ID != 2 {
		t.Fatalf("export jobs = %#v, want only the stored second:perp identity", jobs)
	}
}

// The market selector of an export is a contract form; a form the venue does not list selects nothing.
func TestGenExportKlinesSelectsByContractForm(t *testing.T) {
	symbols := NewCatalog()
	if err := symbols.SetInstruments([]*Instrument{
		{ID: 1, Scope: "v", Kind: KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"},
		{ID: 2, Scope: "v", Kind: KindPerp, Symbol: "BTC/USDT:USDT", Base: "BTC", Quote: "USDT", Settle: "USDT"},
	}); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		market string
		want   int
	}{{"", 2}, {KindSpot, 1}, {KindPerp, 1}, {KindOption, 0}} {
		jobs, _, err := genExportKlines(symbols, []*config.MarketTFSymbolsRange{{
			MarketSymbolsRange: &config.MarketSymbolsRange{MarketRange: &config.MarketRange{
				Venue: "v", Market: tc.market, TimeRange: "1700000000000-1700003600000",
			}}, TimeFrames: []string{"1h"},
		}}, nil)
		if err != nil {
			t.Fatalf("market %q: %v", tc.market, err)
		}
		if len(jobs) != tc.want {
			t.Errorf("market %q: %d export jobs, want %d", tc.market, len(jobs), tc.want)
		}
	}
}
