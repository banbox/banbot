package entry

import (
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/execution/ledger"
)

// TestInstrumentConfigKeysMatchLedger keeps the keys the configuration accepts for one execution.instruments entry
// (config/advanced.go) in step with the serialised fields of ledger.Instrument that decodeFactorFields fills.
func TestInstrumentConfigKeysMatchLedger(t *testing.T) {
	var want []string
	typ := reflect.TypeFor[ledger.Instrument]()
	for i := 0; i < typ.NumField(); i++ {
		f := typ.Field(i)
		if !f.IsExported() || f.Tag.Get("json") == "-" {
			continue
		}
		want = append(want, strings.ToLower(f.Name))
	}
	entry := config.JSONSchema().Properties["execution"].Properties["instruments"].AdditionalProperties
	var got []string
	for key := range entry.Properties {
		got = append(got, strings.ReplaceAll(key, "_", "")) // decodeFactorFields matches names without underscores
	}
	slices.Sort(want)
	slices.Sort(got)
	if !slices.Equal(got, want) {
		t.Fatalf("config accepts instrument keys %v, ledger.Instrument has %v", got, want)
	}
}
