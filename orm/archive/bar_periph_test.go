package archive

import (
	"testing"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormtest"
)

func TestVerifyMatchesOnlyTheInstrumentFamilyTable(t *testing.T) {
	for name, ins := range ormtest.BarPeriphInstruments() {
		for _, fam := range orm.BarFamilies() {
			got := verifyTableMatches(fam.Table("1h"), orm.VerifyKlineSource, ins.BarTable("1h"))
			if got != (fam.Name == name) {
				t.Fatalf("%s instrument, sranges of %s: matched=%v", name, fam.Table("1h"), got)
			}
		}
		if verifyTableMatches("kline_1h", orm.VerifyKlineSource, ins.BarTable("1h")) {
			t.Fatal("a kline_* sranges row is still verified")
		}
	}
	if !verifyTableMatches("mark_1h", "mark", "bar_crypto_1h") || verifyTableMatches("bar_stock_1h", "mark", "bar_stock_1h") {
		t.Fatal("non-kline sources must keep the prefix match")
	}
	if orm.VerifyTablePrefix("kline") != "bar" || orm.VerifyTablePrefix("mark") != "mark" {
		t.Fatal("unexpected sranges prefix of a verify source")
	}
}
