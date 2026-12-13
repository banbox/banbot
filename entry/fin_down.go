package entry

import (
	"context"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/banbox/banbot/rtenv"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	datafund "github.com/banbox/banbot/data/fundamentals"
	"github.com/banbox/banbot/goods"
	ormFin "github.com/banbox/banbot/orm/fin"
	"github.com/banbox/banexg/errs"
	"github.com/spf13/cobra"
)

// newFinDownCommand is `banbot series fin-down`: it downloads the fundamentals (financial statements and
// valuation snapshots) of the configured pair list, or of --pairs, each from the data venue of its market.
func newFinDownCommand() *cobra.Command {
	args := &config.CmdArgs{}
	options := &runtimeCommandFlags{}
	var statements, since string
	var force bool
	command := &cobra.Command{
		Use:     "fin-down",
		Aliases: []string{"sync-fin", "fin_down"},
		Short:   "download fundamentals (financial statements, valuation) of the configured or given symbols",
		Args:    cobra.NoArgs,
		RunE: func(command *cobra.Command, _ []string) error {
			args.ExplicitFlags = explicitCommandFlags(command)
			args.NetDisable, args.CPUProfile, args.MemProfile = options.netDisable, options.cpuProfile, options.memProfile
			if err := runFinDown(command.Context(), args, statements, since, force, command.OutOrStdout()); err != nil {
				return err
			}
			return nil
		},
	}
	bindCommonFlags(args, options, command.Flags(), true)
	bindPairs(args, command.Flags())
	flags := command.Flags()
	flags.StringVar(&statements, "statements", "", "comma-separated statements: "+strings.Join(ormFin.FinStatements(), ", ")+" (default all)")
	flags.StringVar(&since, "since", "", "earliest fiscal period end to request for symbols never synced (default: all the source has)")
	flags.BoolVar(&force, "force", false, "request again even when the last sync is recent")
	return command
}

// finDownOptions turns the flags of fin-down into download options.
func finDownOptions(statements, since string, force bool, location *time.Location, nowMS int64) (datafund.FinDownOptions, *errs.Error) {
	opts := datafund.FinDownOptions{Force: force, NowMS: nowMS}
	for _, name := range strings.Split(statements, ",") {
		name = strings.TrimSpace(name)
		if name == "" {
			continue
		}
		name = strings.TrimPrefix(name, "fin_")
		if !ormFin.IsFinStatement(name) {
			return opts, errs.NewMsg(core.ErrBadConfig, "unknown statement %q, use %s", name, strings.Join(ormFin.FinStatements(), ", "))
		}
		opts.Statements = append(opts.Statements, name)
	}
	if since = strings.TrimSpace(since); since != "" {
		sinceMS, err := btime.ParseTimeMSInLocation(since, location)
		if err != nil {
			return opts, errs.NewMsg(core.ErrBadConfig, "invalid --since %q: %v", since, err)
		}
		opts.SinceMS = sinceMS
	}
	return opts, nil
}

func runFinDown(ctx context.Context, args *config.CmdArgs, statements, since string, force bool, out io.Writer) *errs.Error {
	session, snapshot, err := openExplicitEntrySession(args)
	if err != nil {
		return err
	}
	defer session.close()
	opts, err := finDownOptions(statements, since, force, snapshot.Location(), btime.UTCStamp())
	if err != nil {
		return err
	}
	rt, err := session.newRuntime(snapshot, core.RunModeData, btime.UTCStamp())
	if err != nil {
		return err
	}
	defer func() { rt.Shutdown() }()
	pairs, err := goods.RefreshPairList(&goods.FilterContext{
		Env: &rtenv.Env{Core: rt.Core, Clock: rt.Clock, Symbols: rt.Symbols, Storage: rt.Storage, Markets: rt.Markets, Config: snapshot},
	}, rt.Clock.TimeMS())
	if err != nil {
		return err
	}
	instruments := pairs
	if len(instruments) == 0 {
		return errs.NewMsg(core.ErrBadConfig, "no symbols to download fundamentals for")
	}
	if ctx == nil {
		ctx = rt.Context()
	}
	report, err := datafund.DownFundamentals(ctx, rt.DataDeps(), instruments, opts)
	if report != nil {
		_, _ = fmt.Fprint(out, report.String())
	}
	if err != nil {
		return err
	}
	if report.Instruments == 0 {
		return errs.NewMsg(core.ErrBadConfig, "no data venue of the %d symbols serves fundamentals", len(instruments))
	}
	return report.FirstErr
}
