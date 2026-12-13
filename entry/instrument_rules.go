package entry

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	exgmarket "github.com/banbox/banbot/exg/market"
	exgvenue "github.com/banbox/banbot/exg/venue"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/spf13/cobra"
)

// newImportRulesCommand is `banbot instrument import-rules`: it writes dated rule versions (tick, lot, minimum
// quantity and notional, fees, leverage, ...) of instruments into the instrument master from a YAML or CSV file
// (see ormCatalog.ParseRuleVersions) or from a venue that implements exgvenue.MarketHistoryProvider, so that a backtest applies
// the rules in force at each bar's time.
func newImportRulesCommand() *cobra.Command {
	args := &config.CmdArgs{}
	options := &runtimeCommandFlags{}
	var file, format, venue, fromVenue string
	var since string
	var dryRun bool
	command := &cobra.Command{
		Use:   "import-rules",
		Short: "import dated rule versions of instruments (tick, lot, min_qty, min_notional, fees, leverage) into the master",
		Args:  cobra.NoArgs,
		RunE: func(command *cobra.Command, _ []string) error {
			args.ExplicitFlags = explicitCommandFlags(command)
			args.NetDisable, args.CPUProfile, args.MemProfile = options.netDisable, options.cpuProfile, options.memProfile
			if err := runImportRules(command.Context(), args, file, format, venue, fromVenue, since, dryRun, command.OutOrStdout()); err != nil {
				return err
			}
			return nil
		},
	}
	bindCommonFlags(args, options, command.Flags(), true)
	flags := command.Flags()
	flags.StringVar(&file, "in", "", "rule history file (YAML or CSV)")
	flags.StringVar(&format, "format", "", "yaml or csv (default: by file extension)")
	flags.StringVar(&venue, "venue", "", "venue id of the rows that name none")
	flags.StringVar(&fromVenue, "from-venue", "", "ask this venue's adapter for its market history (needs exgvenue.MarketHistoryProvider)")
	flags.StringVar(&since, "since", "", "with --from-venue: only versions effective at or after this time")
	flags.BoolVar(&dryRun, "dry-run", false, "report what would be written without writing")
	return command
}

func runImportRules(ctx context.Context, args *config.CmdArgs, file, format, venue, fromVenue, since string, dryRun bool, out io.Writer) *errs.Error {
	if (file == "") == (fromVenue == "") {
		return errs.NewMsg(core.ErrBadConfig, "give exactly one of --in <file> and --from-venue <venue>")
	}
	session, snapshot, err := openExplicitEntrySession(args)
	if err != nil {
		return err
	}
	defer session.close()
	if ctx == nil {
		ctx = session.ctx
	}
	var specs []ormCatalog.RuleVersionSpec
	catalog := ormCatalog.NewCatalogWithStorage(session.storage, nil, venue)
	if file != "" {
		data, readErr := os.ReadFile(file)
		if readErr != nil {
			return errs.New(core.ErrIOReadFail, readErr)
		}
		if format == "" {
			format = strings.TrimPrefix(filepath.Ext(file), ".")
		}
		parsed, parseErr := ormCatalog.ParseRuleVersions(data, format, venue)
		if parseErr != nil {
			return errs.New(core.ErrBadConfig, parseErr)
		}
		specs = parsed
	} else {
		var sinceMS int64
		if since != "" {
			ms, parseErr := btime.ParseTimeMSInLocation(since, snapshot.Location())
			if parseErr != nil {
				return errs.NewMsg(core.ErrBadConfig, "invalid --since %q: %v", since, parseErr)
			}
			sinceMS = ms
		}
		rt, rtErr := session.newRuntime(snapshot, core.RunModeData, btime.UTCStamp())
		if rtErr != nil {
			return rtErr
		}
		defer func() { rt.Shutdown() }()
		catalog = rt.Symbols
		if specs, err = marketHistorySpecs(rt.Markets, fromVenue, sinceMS); err != nil {
			return err
		}
	}
	q, conn, err := catalog.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Release()
	report, importErr := ormCatalog.NewCatalogQueries(ormCatalog.On(q).WithSeriesCatalog(catalog), catalog).ImportRuleVersions(ctx, specs, dryRun)
	if report != nil {
		_, _ = fmt.Fprintf(out, "rows=%d instruments=%d written=%d replaced=%d unchanged=%d unknown=%d rejected=%d dry_run=%v\n",
			report.Rows, report.Instruments, report.Written, report.Replaced, report.Unchanged, len(report.Unknown), len(report.Rejected), dryRun)
		for _, item := range report.Unknown {
			_, _ = fmt.Fprintf(out, "unknown instrument: %s\n", item)
		}
		for _, item := range report.Rejected {
			_, _ = fmt.Fprintf(out, "rejected: %s\n", item)
		}
	}
	if importErr != nil {
		return errs.New(core.ErrDbExecFail, importErr)
	}
	if report != nil && len(report.Rejected) > 0 {
		return errs.NewMsg(core.ErrBadConfig, "%d rows are not before the current version of their instrument", len(report.Rejected))
	}
	return nil
}

// marketHistorySpecs asks the adapter of venue for its dated market info.
func marketHistorySpecs(markets *exgmarket.Markets, venue string, sinceMS int64) ([]ormCatalog.RuleVersionSpec, *errs.Error) {
	var exchange banexg.BanExchange
	for _, market := range markets.List() {
		if market.DataVenueID() == venue {
			exchange = market.DataExchange()
		} else if market.TradeVenueID() == venue {
			exchange = market.PaperExchange()
		}
		if exchange != nil {
			break
		}
	}
	if exchange == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "venue %q is not a venue of the configured markets", venue)
	}
	provider, ok := exgvenue.Capability[exgvenue.MarketHistoryProvider](exchange)
	if !ok {
		return nil, errs.NewMsg(core.ErrBadConfig, "venue %q offers no historical market info (its adapter does not implement exgvenue.MarketHistoryProvider); use --in with a rule history file", venue)
	}
	history, err := provider.FetchMarketHistory(nil, sinceMS, nil)
	if err != nil {
		return nil, err
	}
	specs, convErr := ormCatalog.RuleVersionSpecsFromMarkets(venue, exchange.Info(), history)
	if convErr != nil {
		return nil, errs.New(core.ErrBadConfig, convErr)
	}
	return specs, nil
}
