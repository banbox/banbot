package tool

import (
	"encoding/json"
	"fmt"
	"github.com/banbox/banbot/cli/cmdkit"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

func fakeVenues() venueSource {
	descs := map[string]*banexg.Description{
		"alpha": {ID: "alpha", Name: "Alpha", Assets: []string{"crypto"}, Markets: []string{"spot", "linear"}, TestEnv: true,
			HostVariants: []string{"demo"}, Capabilities: []string{"OHLCVFetcher", "OrderTrader"},
			Verification: banexg.VerifyTestnet, VerificationScope: "Spot testnet only."},
		"beta": {ID: "beta", Name: "Beta", Assets: []string{"stock", "etf"}, Capabilities: []string{"OHLCVFetcher"},
			Verification: banexg.VerifyNotApplicable, VerificationScope: "Nothing run live."},
		"gamma": {ID: "gamma", Name: "Gamma", Assets: []string{"forex"}, Capabilities: []string{"OrderTrader"}, TestEnv: true,
			Verification: banexg.VerifyNone, VerificationScope: "Offline only."},
	}
	creds := map[string][]string{"alpha": {"api_key", "api_secret"}, "gamma": {"uid|api_key"}}
	return venueSource{
		names:    func() []string { return []string{"gamma", "alpha", "beta"} },
		describe: func(n string) (*banexg.Description, *errs.Error) { return descs[n], nil },
		creds:    func(n string) ([]string, error) { return creds[n], nil },
	}
}

func TestVenuesPayloadGolden(t *testing.T) {
	venues, err := listVenues(fakeVenues(), nil)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.MarshalIndent(cmdkit.NormalizeEmptyCollections(VenuesPayload{SchemaVersion: VenuesSchemaVersion, Venues: venues}), "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	raw = append(raw, '\n')
	path := filepath.Join("testdata", "venues_payload.golden.json")
	if *updateGolden {
		if err := os.WriteFile(path, raw, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	want, err := os.ReadFile(path)
	if err != nil || string(want) != string(raw) {
		t.Fatalf("the venues JSON shape changed (go test ./cli/tool -run TestVenuesPayloadGolden -update): %v\n%s", err, raw)
	}
	if _, err := listVenues(fakeVenues(), []string{"nope"}); err == nil {
		t.Fatal("unknown venue accepted")
	}
}

// The real registry: every venue is listed, trading ones can run prod, data-only ones never claim it, and no
// list is null.
func TestVenuesRealRegistry(t *testing.T) {
	venues, err := listVenues(registryVenues(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(venues) < 30 {
		t.Fatalf("only %d venues", len(venues))
	}
	for _, v := range venues {
		if v.AssetClasses == nil || v.Credentials == nil || v.Capabilities == nil || v.DefaultMarkets == nil || v.HostVariants == nil {
			t.Fatalf("%s: null list", v.Name)
		}
		if (v.Role == VenueRoleTradable) != v.Modes.Prod || v.Modes.Testnet && !v.Modes.Prod || v.Verification == "" {
			t.Fatalf("%s: inconsistent entry %+v", v.Name, v)
		}
	}
}

func venuesRepoRoot(t *testing.T) string {
	t.Helper()
	dir, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	for ; ; dir = filepath.Dir(dir) {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir
		}
		if dir == filepath.Dir(dir) {
			t.Fatal("repository root not found")
		}
	}
}

var venueDocLabels = map[string]struct{ yes, no string }{"zh-CN": {"是", "否"}, "en-US": {"yes", "no"}}

func venueDocRow(v VenueEntry, yes, no string) string {
	yn := func(b bool) string {
		if b {
			return yes
		}
		return no
	}
	return fmt.Sprintf("| `%s` | %s | `%s` | %s | %s | %s | `%s` |", v.Name, strings.Join(v.AssetClasses, ", "), v.Role,
		yn(v.Modes.DryRun), yn(v.Modes.Testnet), yn(v.Modes.Prod), v.Verification)
}

// TestDocsVenueTableMatchesRegistry keeps the venue table of the bandoc multi-market page (both languages) equal
// to what `tool venues` reports: one row per registered venue. UPDATE_VENUE_DOC=1 prints the rows.
func TestDocsVenueTableMatchesRegistry(t *testing.T) {
	venues, err := listVenues(registryVenues(), nil)
	if err != nil {
		t.Fatal(err)
	}
	for lang, lbl := range venueDocLabels {
		var want []string
		for _, v := range venues {
			want = append(want, venueDocRow(v, lbl.yes, lbl.no))
		}
		if os.Getenv("UPDATE_VENUE_DOC") == "1" {
			t.Logf("%s rows:\n%s", lang, strings.Join(want, "\n"))
		}
		data, err := os.ReadFile(filepath.Join(venuesRepoRoot(t), "bandoc", lang, "guide", "multi_market.md"))
		if err != nil {
			t.Fatal(err)
		}
		var got []string
		row := regexp.MustCompile("(?m)^\\| `(\\w+)` \\|.*\\| `(testnet_verified|partly_verified|not_verified|not_applicable)` \\|$")
		for _, m := range row.FindAllString(string(data), -1) {
			got = append(got, m)
		}
		if !slices.Equal(got, want) {
			t.Errorf("%s: venue table differs from the registry (UPDATE_VENUE_DOC=1 go test ./cli/tool -run TestDocsVenueTable -v prints the rows)\n got %d rows, want %d", lang, len(got), len(want))
			for i := range min(len(got), len(want)) {
				if got[i] != want[i] {
					t.Errorf("first difference:\n got  %s\n want %s", got[i], want[i])
					break
				}
			}
		}
	}
}
