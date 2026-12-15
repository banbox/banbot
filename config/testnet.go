package config

import (
	"fmt"
	"strings"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/internal/registry"
	"github.com/banbox/banexg/bex"
)

// TestnetMarker is the label of the test environment in refusals, notifications and dashboards: a testnet account is
// never mistaken for production.
const TestnetMarker = "TESTNET"

type venueTest struct {
	kind string
	err  error
}

// venueTestCache memoises the test environment of each venue; the venue names are the process-global bex registry's.
var venueTestCache = registry.New[string, *venueTest]("venue test environment")

// describeVenueTestKind is bex.Describe reduced to the venue's test environment kind (banexg.TestKind*, "" = none);
// tests replace it.
var describeVenueTestKind = func(venue string) (string, error) {
	desc, err := bex.Describe(venue)
	if err != nil {
		return "", fmt.Errorf("%s", err.Short())
	}
	return desc.TestKind, nil
}

// VenueTestKind reports how a venue offers its test environment: banexg.TestKindHosts (testnet or sandbox hosts),
// TestKindHeader (demo trading on the production REST host), TestKindAccount (a simulated account) or "" when the
// venue has none. The facts are the venue's own declaration (bex.Describe); an unregistered venue is an error.
func VenueTestKind(venue string) (string, error) {
	item, _ := venueTestCache.GetOrCreate(venue, func() *venueTest {
		item := &venueTest{}
		if !venueKnown(venue) {
			item.err = fmt.Errorf("unknown venue %q", venue)
		} else {
			item.kind, item.err = describeVenueTestKind(venue)
		}
		return item
	})
	return item.kind, item.err
}

// TestnetIssues is the rule of env: test: every trading venue of the markets must offer a test environment, else
// the run is refused (CodeVenueNoTestnet) and never falls back to the production hosts of the venue. The markets'
// data venues are not asked: klines and the instrument master are read from production, without credentials. Other
// environments have no testnet rule.
func (c *Config) TestnetIssues() []Issue {
	if c == nil || c.Env != core.RunEnvTest {
		return nil
	}
	var issues []Issue
	for _, label := range c.MarketLabels() {
		market := c.Markets[label]
		venue := market.TradeVenue()
		if venue == "" {
			continue
		}
		field := "markets." + label + ".broker"
		if market.Venue != "" {
			field = "markets." + label + ".venue"
		}
		kind, err := VenueTestKind(venue)
		switch {
		case err != nil:
			issues = append(issues, *NewIssue(CodeVenueUnknown, field, "%s: %v", field, err))
		case kind == "":
			issues = append(issues, *NewIssue(CodeVenueNoTestnet, field, "%s: venue %q has no test environment (env: test needs a venue with a testnet, sandbox or demo trading; use env: dry_run to rehearse on paper, or env: prod)", field, venue))
		}
	}
	return issues
}

// EnvLabel names a run environment for people: "TESTNET" for the test environment, "PROD" for production, "DRY_RUN"
// for paper trading. Every notification, dashboard header and log identity of a run uses it.
func EnvLabel(env string) string {
	switch env {
	case core.RunEnvTest:
		return TestnetMarker
	case core.RunEnvProd:
		return "PROD"
	}
	return strings.ToUpper(core.RunEnvDryRun)
}
