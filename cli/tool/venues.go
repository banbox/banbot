package tool

import (
	"cmp"
	"fmt"
	"slices"

	"github.com/banbox/banbot/cli/cmdkit"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/bex"
	"github.com/banbox/banexg/errs"
	"github.com/spf13/cobra"
)

// VenuesSchemaVersion is the schema_version of the `tool venues --json` result.
const VenuesSchemaVersion = 1

// Roles of a venue: it can place orders (the OrderTrader capability) or only serves data.
const (
	VenueRoleTradable = "tradable"
	VenueRoleDataOnly = "data_only"
)

// VenueModes says which run environments the venue can serve. All three derive from facts the venue declares
// (capabilities, whether its constructor accepts the test environment), not from a list kept in banbot.
type VenueModes struct {
	// DryRun: the venue serves candles (OHLCVFetcher), so a dry-run account can trade its market with simulated fills.
	DryRun bool `json:"dry_run"`
	// Testnet: it trades (OrderTrader) and its constructor accepts the test environment (env: test).
	Testnet bool `json:"testnet"`
	// Prod: it trades (OrderTrader) against the real venue.
	Prod bool `json:"prod"`
}

// VenueEntry is one registered venue of the banexg registry.
type VenueEntry struct {
	Name         string   `json:"name"`
	DisplayName  string   `json:"display_name"`
	AssetClasses []string `json:"asset_classes"`
	// DefaultMarkets are the market types the adapter loads by default (spot, linear, inverse, option); empty when
	// the adapter does not declare any. They are defaults, not a guarantee of support.
	DefaultMarkets []string   `json:"default_markets"`
	Role           string     `json:"role"`
	Modes          VenueModes `json:"modes"`
	// Credentials are the account secret keys the venue requires ("a|b": one of them is enough).
	Credentials []string `json:"credentials"`
	// HostVariants are the named host sets the venue accepts besides prod/test (config venues.<v>.site / env).
	HostVariants []string `json:"host_variants"`
	// Capabilities are the capability interfaces the adapter implements.
	Capabilities []string `json:"capabilities"`
	// Verification is how far the adapter was checked on the real venue: testnet_verified, partly_verified,
	// not_verified or not_applicable (data-only source, local rules); VerificationScope says what was covered.
	Verification      string `json:"verification"`
	VerificationScope string `json:"verification_scope"`
}

// VenuesPayload is the `data` of `tool venues --json`.
type VenuesPayload struct {
	SchemaVersion int          `json:"schema_version"`
	Venues        []VenueEntry `json:"venues"`
}

// venueSource is where the venue facts come from: the banexg registry, replaced in tests.
type venueSource struct {
	names    func() []string
	describe func(name string) (*banexg.Description, *errs.Error)
	creds    func(name string) ([]string, error)
}

func registryVenues() venueSource {
	return venueSource{
		names: func() []string {
			entries := bex.Find[banexg.Venue]()
			names := make([]string, len(entries))
			for i, entry := range entries {
				names[i] = entry.Name
			}
			return names
		},
		describe: bex.Describe,
		creds:    config.RequiredCredentialKeys,
	}
}

// listVenues describes the named venues of src (all when names is empty), sorted by name.
func listVenues(src venueSource, names []string) ([]VenueEntry, error) {
	all := src.names()
	if len(names) == 0 {
		names = all
	}
	out := make([]VenueEntry, 0, len(names))
	for _, name := range names {
		if !slices.Contains(all, name) {
			return nil, cmdkit.Fail("invalid_arguments", fmt.Sprintf("Unknown venue %q.", name))
		}
		desc, derr := src.describe(name)
		if derr != nil {
			return nil, fmt.Errorf("describe venue %s: %s", name, derr.Short())
		}
		creds, err := src.creds(name)
		if err != nil {
			return nil, err
		}
		out = append(out, venueEntry(name, desc, creds))
	}
	slices.SortFunc(out, func(a, b VenueEntry) int { return cmp.Compare(a.Name, b.Name) })
	return out, nil
}

func venueEntry(name string, desc *banexg.Description, creds []string) VenueEntry {
	has := func(capability string) bool { return slices.Contains(desc.Capabilities, capability) }
	trades := has("OrderTrader")
	entry := VenueEntry{
		Name: name, DisplayName: desc.Name,
		AssetClasses:   nonNil(desc.Assets),
		DefaultMarkets: nonNil(desc.Markets),
		Role:           VenueRoleDataOnly,
		Modes:          VenueModes{DryRun: has("OHLCVFetcher"), Prod: trades, Testnet: trades && desc.TestEnv},
		Credentials:    nonNil(creds),
		HostVariants:   nonNil(desc.HostVariants),
		Capabilities:   nonNil(desc.Capabilities),
		Verification:   desc.Verification, VerificationScope: desc.VerificationScope,
	}
	if trades {
		entry.Role = VenueRoleTradable
	}
	return entry
}

func nonNil(items []string) []string {
	if items == nil {
		return []string{}
	}
	return slices.Clone(items)
}

// NewVenues is `tool venues`: the directory of the venues the banexg registry offers, with the asset classes and
// market types each covers, the credentials it needs, whether it trades or only serves data, the run
// environments it can serve and how far it was verified on the real venue. It reads no configuration, database or
// network.
func NewVenues() *cobra.Command {
	var only []string
	cmd := &cobra.Command{Use: "venues", Short: "list the venues of the exchange registry with their asset classes, credentials, capabilities and verification", Args: cobra.NoArgs}
	cmd.Flags().StringSliceVar(&only, "venue", nil, "only these venues (repeatable)")
	cmdkit.AddJSONQuery(cmd, func(*cobra.Command, []string) (any, error) {
		venues, err := listVenues(registryVenues(), only)
		if err != nil {
			return nil, err
		}
		return VenuesPayload{SchemaVersion: VenuesSchemaVersion, Venues: venues}, nil
	})
	return cmd
}
