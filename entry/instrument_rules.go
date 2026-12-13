package entry

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/core"
	exgmarket "github.com/banbox/banbot/exg/market"
	exgvenue "github.com/banbox/banbot/exg/venue"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// ImportRulesRequest are the inputs of `instrument import-rules`: exactly one of File (YAML or CSV rule history)
// and FromVenue (a venue adapter that implements exgvenue.MarketHistoryProvider).
type ImportRulesRequest struct {
	File      string
	Format    string // yaml or csv; empty = by file extension
	Venue     string // venue id of the rows that name none
	FromVenue string
	Since     string // with FromVenue: only versions effective at or after this time
	DryRun    bool
}

// RunImportRules writes dated rule versions (tick, lot, minimum quantity and notional, fees, leverage, ...) of
// instruments into the instrument master (see ormCatalog.ParseRuleVersions), so that a backtest applies the
// rules in force at each bar's time.
func RunImportRules(ctx context.Context, p Process, req ImportRulesRequest, out io.Writer) *errs.Error {
	file, format, venue, fromVenue, since, dryRun := req.File, req.Format, req.Venue, req.FromVenue, req.Since, req.DryRun
	if (file == "") == (fromVenue == "") {
		return errs.NewMsg(core.ErrBadConfig, "give exactly one of --in <file> and --from-venue <venue>")
	}
	session, snapshot, err := openExplicitEntrySession(p)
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
