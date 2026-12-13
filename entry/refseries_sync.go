package entry

import (
	"context"
	"fmt"
	"io"
	"strings"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/core"
	datasource "github.com/banbox/banbot/data/source"
	"github.com/banbox/banexg/errs"
)

// RefSyncRequest are the inputs of `series ref-sync`: group memberships (index constituents, sectors, flags),
// FX rates, yield curves, overnight financing rates and bond terms to bring up to date.
type RefSyncRequest struct {
	Groups, GroupKinds, FX, Curves []string
	GroupParams                    map[string]string
	Swap, Bonds, Force             bool
}

// refSyncOptions turns the flags of ref-sync into sync options.
func refSyncOptions(flags RefSyncRequest, nowMS int64) (datasource.RefSyncOptions, *errs.Error) {
	opts := datasource.RefSyncOptions{NowMS: nowMS, SwapRates: flags.Swap, Bonds: flags.Bonds}
	if flags.Force {
		opts.MaxAgeMS = 1
	}
	for _, group := range flags.Groups {
		if group = strings.TrimSpace(group); group != "" {
			opts.Groups = append(opts.Groups, group)
		}
	}
	for _, kind := range flags.GroupKinds {
		if kind = strings.TrimSpace(kind); kind != "" {
			opts.GroupKinds = append(opts.GroupKinds, kind)
		}
	}
	if len(flags.GroupParams) > 0 {
		opts.GroupParams = make(map[string]interface{}, len(flags.GroupParams))
		for key, value := range flags.GroupParams {
			opts.GroupParams[key] = value
		}
	}
	for _, text := range flags.FX {
		pair, source, _ := strings.Cut(strings.TrimSpace(text), "@")
		base, quote, ok := strings.Cut(pair, "/")
		base, quote = strings.ToUpper(strings.TrimSpace(base)), strings.ToUpper(strings.TrimSpace(quote))
		if !ok || base == "" || quote == "" {
			return opts, errs.NewMsg(core.ErrBadConfig, "invalid --fx %q, use BASE/QUOTE or BASE/QUOTE@venue", text)
		}
		opts.FXPairs = append(opts.FXPairs, datasource.RefFXPair{Base: base, Quote: quote, Source: strings.TrimSpace(source)})
	}
	for _, text := range flags.Curves {
		parts := strings.Split(strings.TrimSpace(text), ":")
		if len(parts) != 3 || parts[0] == "" || parts[1] == "" || parts[2] == "" {
			return opts, errs.NewMsg(core.ErrBadConfig, "invalid --curves %q, use venue:curve:currency", text)
		}
		opts.Curves = append(opts.Curves, datasource.RefCurve{Source: parts[0], Curve: parts[1], Currency: strings.ToUpper(parts[2])})
	}
	if len(opts.Groups)+len(opts.GroupKinds)+len(opts.FXPairs)+len(opts.Curves) == 0 && !opts.SwapRates && !opts.Bonds {
		return opts, errs.NewMsg(core.ErrBadConfig, "nothing to sync: give --groups, --group-kinds, --fx, --curves, --swap or --bonds")
	}
	return opts, nil
}

// RunRefSync brings reference data up to date from the data venues of the configured markets.
func RunRefSync(ctx context.Context, p Process, flags RefSyncRequest, out io.Writer) *errs.Error {
	opts, err := refSyncOptions(flags, btime.UTCStamp())
	if err != nil {
		return err
	}
	session, snapshot, err := openExplicitEntrySession(p)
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
