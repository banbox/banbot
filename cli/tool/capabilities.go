package tool

import (
	"context"

	"github.com/banbox/banbot/cli/cmdkit"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm/readmodel"
	"github.com/spf13/cobra"
)

// CapabilitiesPayload is the payload of `tool capabilities`: the declared capabilities of every rule profile
// and the markets configured to use them. It reads no database unless --coverage is given.
type CapabilitiesPayload struct {
	SchemaVersion int                          `json:"schema_version"`
	Backend       string                       `json:"backend"` // "" without --coverage (no database is opened)
	Profiles      []*readmodel.ProfileView     `json:"profiles"`
	Coverage      *readmodel.ReferenceCoverage `json:"coverage"` // null without --coverage
}

// NewCapabilities is `tool capabilities`: the static capability declarations of the rule profiles (time zone,
// description, verification maturity with its evidence, adjustment factors, continuous contracts, option chains,
// fundamentals). With --coverage it also reads what the database stores for fundamentals, index constituents and
// FX rates, aggregated by the database; --statement and --fx-pairs add the per-instrument ranges.
func NewCapabilities() *cobra.Command {
	var source cmdkit.ConfigSourceFlags
	var coverage, fxPairs bool
	var statement, cursor string
	var limit int
	cmd := &cobra.Command{Use: "capabilities", Short: "show the declared capabilities of the rule profiles and, with --coverage, the stored fundamentals, constituents and FX rates", Args: cobra.NoArgs}
	source.Bind(cmd.Flags())
	cmd.Flags().BoolVar(&coverage, "coverage", false, "also read what the database stores for fundamentals, index constituents and FX rates")
	cmd.Flags().StringVar(&statement, "statement", "", "with --coverage: list the instruments of one fundamentals statement (income, balance, cashflow, valuation)")
	cmd.Flags().BoolVar(&fxPairs, "fx-pairs", false, "with --coverage: list the stored currency pairs with their ranges")
	cmd.Flags().StringVar(&cursor, "cursor", "", "next of the previous page of --statement or --fx-pairs")
	cmd.Flags().IntVar(&limit, "limit", readmodel.DefaultLimit, "page size of --statement and --fx-pairs (1 to 500)")
	cmdkit.AddJSONQuery(cmd, func(cmd *cobra.Command, _ []string) (any, error) {
		if !coverage && (statement != "" || fxPairs || cursor != "") {
			return nil, cmdkit.Fail("invalid_arguments", "--statement, --fx-pairs and --cursor need --coverage.")
		}
		if statement != "" && fxPairs {
			return nil, cmdkit.Fail("invalid_arguments", "Use one of --statement and --fx-pairs.")
		}
		profiles, err := readmodel.ListProfiles()
		if err != nil {
			return nil, err
		}
		if !coverage {
			return CapabilitiesPayload{SchemaVersion: readmodel.SchemaVersion, Profiles: profiles}, nil
		}
		return cmdkit.QueryCatalog(cmd.Context(), &source, func(ctx context.Context, r *readmodel.Reader, _ *config.Config) (any, error) {
			cov, err := r.ReferenceCoverage(ctx, readmodel.ReferenceCoverageQuery{Statement: statement, FXPairs: fxPairs, Cursor: cursor, Limit: limit})
			if err != nil {
				return nil, readError(err)
			}
			return CapabilitiesPayload{SchemaVersion: readmodel.SchemaVersion, Backend: r.Backend(), Profiles: profiles, Coverage: cov}, nil
		})
	})
	return cmd
}
