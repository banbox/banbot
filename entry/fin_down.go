package entry

import (
	"context"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/banbox/banbot/rtenv"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/core"
	datafund "github.com/banbox/banbot/data/fundamentals"
	"github.com/banbox/banbot/goods"
	ormFin "github.com/banbox/banbot/orm/fin"
	"github.com/banbox/banexg/errs"
)

// FinDownRequest are the inputs of `series fin-down`: the statements (comma separated, empty = all), the
// earliest fiscal period end to request for symbols never synced and whether to ignore the last sync time.
type FinDownRequest struct {
	Statements string
	Since      string
	Force      bool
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

// RunFinDown downloads the fundamentals (financial statements and valuation snapshots) of the configured pair
// list, or of the load options' pairs, each from the data venue of its market.
func RunFinDown(ctx context.Context, p Process, req FinDownRequest, out io.Writer) *errs.Error {
	session, snapshot, err := openExplicitEntrySession(p)
	if err != nil {
		return err
	}
	defer session.close()
	opts, err := finDownOptions(req.Statements, req.Since, req.Force, snapshot.Location(), btime.UTCStamp())
	if err != nil {
		return err
	}
	rt, err := session.newRuntime(snapshot, core.RunModeData, btime.UTCStamp())
	if err != nil {
		return err
	}
	defer func() { rt.Shutdown() }()
	pairs, err := goods.RefreshPairList(&goods.FilterContext{
		Env: &rtenv.Env{Core: rt.Core, Clock: rt.Clock, Symbols: rt.Symbols, Storage: rt.Storage, Markets: rt.Markets, Kill: rt.Kill, Config: snapshot},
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
