package entry

import (
	"context"
	"fmt"
	"io"
	"strings"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	datasource "github.com/banbox/banbot/data/source"
	"github.com/banbox/banexg/errs"
	"github.com/spf13/cobra"
)

// refSyncFlags are the flags of `banbot series ref-sync`.
type refSyncFlags struct {
	groups, groupKinds, fx, curves []string
	groupParams                    map[string]string
	swap, force                    bool
}

// newRefSyncCommand is `banbot series ref-sync`: it brings reference data up to date from the data venues of
// the configured markets: group memberships (index constituents, sectors, flags), FX rates, yield curves and
// overnight financing rates.
func newRefSyncCommand() *cobra.Command {
	args := &config.CmdArgs{}
	options := &runtimeCommandFlags{}
	flags := &refSyncFlags{}
	command := &cobra.Command{
		Use:     "ref-sync",
		Aliases: []string{"sync-ref", "ref_sync"},
		Short:   "sync reference data: group memberships, FX rates, yield curves, swap rates",
		Args:    cobra.NoArgs,
		RunE: func(command *cobra.Command, _ []string) error {
			args.ExplicitFlags = explicitCommandFlags(command)
			args.NetDisable, args.CPUProfile, args.MemProfile = options.netDisable, options.cpuProfile, options.memProfile
			if err := runRefSync(command.Context(), args, flags, command.OutOrStdout()); err != nil {
				return err
			}
			return nil
		},
	}
	bindCommonFlags(args, options, command.Flags(), true)
	set := command.Flags()
	set.StringSliceVar(&flags.groups, "groups", nil, "membership groups, e.g. index:000300.SH,flag:risk_warning")
	set.StringSliceVar(&flags.groupKinds, "group-kinds", nil, "sync every group of these kinds that a venue lists, e.g. sector")
	set.StringToStringVar(&flags.groupParams, "group-param", nil, "key=value passed to the venue's group listing (e.g. the classification scheme)")
	set.StringSliceVar(&flags.fx, "fx", nil, "currency pairs BASE/QUOTE, optionally BASE/QUOTE@venue")
	set.StringSliceVar(&flags.curves, "curves", nil, "yield curves as venue:curve:currency")
	set.BoolVar(&flags.swap, "swap", false, "store today's overnight financing rates of the venues that publish them")
	set.BoolVar(&flags.force, "force", false, "request again even when the last sync is recent")
	return command
}

// refSyncOptions turns the flags of ref-sync into sync options.
func refSyncOptions(flags *refSyncFlags, nowMS int64) (datasource.RefSyncOptions, *errs.Error) {
	opts := datasource.RefSyncOptions{NowMS: nowMS, SwapRates: flags.swap}
	if flags.force {
		opts.MaxAgeMS = 1
	}
	for _, group := range flags.groups {
		if group = strings.TrimSpace(group); group != "" {
			opts.Groups = append(opts.Groups, group)
		}
	}
	for _, kind := range flags.groupKinds {
		if kind = strings.TrimSpace(kind); kind != "" {
			opts.GroupKinds = append(opts.GroupKinds, kind)
		}
	}
	if len(flags.groupParams) > 0 {
		opts.GroupParams = make(map[string]interface{}, len(flags.groupParams))
		for key, value := range flags.groupParams {
			opts.GroupParams[key] = value
		}
	}
	for _, text := range flags.fx {
		pair, source, _ := strings.Cut(strings.TrimSpace(text), "@")
		base, quote, ok := strings.Cut(pair, "/")
		base, quote = strings.ToUpper(strings.TrimSpace(base)), strings.ToUpper(strings.TrimSpace(quote))
		if !ok || base == "" || quote == "" {
			return opts, errs.NewMsg(core.ErrBadConfig, "invalid --fx %q, use BASE/QUOTE or BASE/QUOTE@venue", text)
		}
		opts.FXPairs = append(opts.FXPairs, datasource.RefFXPair{Base: base, Quote: quote, Source: strings.TrimSpace(source)})
	}
	for _, text := range flags.curves {
		parts := strings.Split(strings.TrimSpace(text), ":")
		if len(parts) != 3 || parts[0] == "" || parts[1] == "" || parts[2] == "" {
			return opts, errs.NewMsg(core.ErrBadConfig, "invalid --curves %q, use venue:curve:currency", text)
		}
		opts.Curves = append(opts.Curves, datasource.RefCurve{Source: parts[0], Curve: parts[1], Currency: strings.ToUpper(parts[2])})
	}
	if len(opts.Groups)+len(opts.GroupKinds)+len(opts.FXPairs)+len(opts.Curves) == 0 && !opts.SwapRates {
		return opts, errs.NewMsg(core.ErrBadConfig, "nothing to sync: give --groups, --group-kinds, --fx, --curves or --swap")
	}
	return opts, nil
}

func runRefSync(ctx context.Context, args *config.CmdArgs, flags *refSyncFlags, out io.Writer) *errs.Error {
	opts, err := refSyncOptions(flags, btime.UTCStamp())
	if err != nil {
		return err
	}
	session, snapshot, err := openExplicitEntrySession(args)
	if err != nil {
		return err
	}
	defer session.close()
	rt, err := session.newRuntime(snapshot, core.RunModeData, btime.UTCStamp())
	if err != nil {
		return err
	}
	defer func() { rt.Shutdown() }()
	if ctx == nil {
		ctx = rt.Context()
	}
	report, err := datasource.SyncReferenceData(ctx, rt.Storage, rt.Symbols, rt.Markets, opts)
	if report != nil {
		for _, item := range report.Items {
			switch {
			case item.Err != nil:
				_, _ = fmt.Fprintf(out, "%s %s @%s: FAILED %s\n", item.Kind, item.Name, item.Source, item.Err.Short())
			case item.Skipped:
				_, _ = fmt.Fprintf(out, "%s %s @%s: fresh\n", item.Kind, item.Name, item.Source)
			default:
				_, _ = fmt.Fprintf(out, "%s %s @%s: %d written, %d unknown symbols\n", item.Kind, item.Name, item.Source, item.Written, item.Unknown)
			}
		}
		if len(report.Items) == 0 && err == nil {
			return errs.NewMsg(core.ErrBadConfig, "no data venue of the configured markets serves the requested reference data")
		}
	}
	if err != nil {
		return err
	}
	if failed := report.Failed(); len(failed) > 0 {
		return failed[0].Err
	}
	return nil
}
