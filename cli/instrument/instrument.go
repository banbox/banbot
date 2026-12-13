// Package instrument defines the `banbot instrument` command group: the instrument master.
package instrument

import (
	"context"
	"io"

	"github.com/banbox/banbot/cli/cmdkit"
	"github.com/banbox/banbot/entry"
	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
)

// ImportRulesOptions are the flags of `instrument import-rules`.
type ImportRulesOptions struct {
	cmdkit.Common
	cmdkit.Deadlock
	File      string
	Format    string
	Venue     string
	FromVenue string
	Since     string
	DryRun    bool
}

func (o *ImportRulesOptions) Bind(fs *pflag.FlagSet) {
	o.Common.Bind(fs)
	o.Deadlock.Bind(fs)
	fs.StringVar(&o.File, "in", "", "rule history file (YAML or CSV)")
	fs.StringVar(&o.Format, "format", "", "yaml or csv (default: by file extension)")
	fs.StringVar(&o.Venue, "venue", "", "venue id of the rows that name none")
	fs.StringVar(&o.FromVenue, "from-venue", "", "ask this venue's adapter for its market history (needs exgvenue.MarketHistoryProvider)")
	fs.StringVar(&o.Since, "since", "", "with --from-venue: only versions effective at or after this time")
	fs.BoolVar(&o.DryRun, "dry-run", false, "report what would be written without writing")
}

func (o *ImportRulesOptions) Validate() error { return nil }

// NewImportRules is `instrument import-rules`: it writes dated rule versions (tick, lot, minimum quantity and
// notional, fees, leverage, ...) of instruments into the instrument master from a YAML or CSV file or from a
// venue that provides its market history, so that a backtest applies the rules in force at each bar's time.
func NewImportRules() *cobra.Command {
	return cmdkit.CommandOut("import-rules", "import dated rule versions of instruments (tick, lot, min_qty, min_notional, fees, leverage) into the master", &ImportRulesOptions{},
		func(ctx context.Context, o *ImportRulesOptions, out io.Writer) error {
			return cmdkit.Err(entry.RunImportRules(ctx, o.Process(), entry.ImportRulesRequest{
				File: o.File, Format: o.Format, Venue: o.Venue, FromVenue: o.FromVenue, Since: o.Since, DryRun: o.DryRun,
			}, out))
		})
}
