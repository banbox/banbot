package entry

import (
	"context"
	"fmt"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	datasource "github.com/banbox/banbot/data/source"
	"github.com/banbox/banbot/goods"
	"github.com/banbox/banbot/orm"
	ormSeries "github.com/banbox/banbot/orm/series"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banbot/series"
	"github.com/banbox/banexg/errs"
	utils2 "github.com/banbox/banexg/utils"
)

// RunSeriesDown downloads the registered custom series named by names (empty = every registered source), in the
// bar periods timeFrames (empty = each source's default period). A source without a requested period is an error
// when it was named, and skipped otherwise.
func RunSeriesDown(p Process, names, timeFrames []string) *errs.Error {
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
	cfg := snapshot.View()
	sources, err := resolveSeriesSourcesWithCatalog(rt.Catalog, names)
	if err != nil {
		return err
	}
	if len(sources) == 0 {
		return errs.NewMsg(core.ErrBadConfig, "no custom series sources are registered")
	}
	pairs, err := goods.RefreshPairList(&goods.FilterContext{
		Env: &rtenv.Env{Core: rt.Core, Clock: rt.Clock, Symbols: rt.Symbols, Storage: rt.Storage, Markets: rt.Markets, Kill: rt.Kill, Config: config.WrapSpec(cfg, snapshot.DataDir())},
	}, rt.Clock.TimeMS())
	if err != nil {
		return err
	}
	targets := pairs
	var startMS, endMS int64
	if cfg.TimeRange != nil {
		startMS, endMS = cfg.TimeRange.StartMS, cfg.TimeRange.EndMS
	}
	return ensureSeriesRanges(rt.Context(), rt.Catalog, ormSeries.NewSeriesRepo(rt.Storage), sources, targets,
		timeFrames, len(names) > 0, startMS, endMS, rt.Clock.TimeMS())
}

func resolveSeriesSourcesWithCatalog(catalog *datasource.DataSourceCatalog, names []string) ([]datasource.DataSource, *errs.Error) {
	if catalog == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "custom series catalog is not configured")
	}
	if len(names) == 0 {
		return registeredSeriesSourcesWithCatalog(catalog), nil
	}
	sources := make([]datasource.DataSource, 0, len(names))
	seen := make(map[string]bool, len(names))
	for _, name := range names {
		if seen[name] {
			continue
		}
		source := catalog.GetDataSource(name)
		if source == nil {
			return nil, errs.NewMsg(core.ErrBadConfig, "custom series source %q is not registered", name)
		}
		seen[name] = true
		sources = append(sources, source)
	}
	return sources, nil
}

// RegisteredSeriesSources lists the statically registered source definitions
// through a throwaway catalog; no Runtime is involved.
func RegisteredSeriesSources() ([]datasource.DataSource, error) {
	catalog, err := datasource.RuntimeCatalogFromRegisteredSources()
	if err != nil {
		return nil, err
	}
	return registeredSeriesSourcesWithCatalog(catalog), nil
}

func registeredSeriesSourcesWithCatalog(catalog *datasource.DataSourceCatalog) []datasource.DataSource {
	if catalog == nil {
		return nil
	}
	names := catalog.ListDataSources()
	sources := make([]datasource.DataSource, 0, len(names))
	for _, name := range names {
		if source := catalog.GetDataSource(name); source != nil {
			sources = append(sources, source)
		}
	}
	return sources
}

func ensureSeriesRanges(ctx context.Context, catalog *datasource.DataSourceCatalog, repo ormSeries.SeriesRepo, sources []datasource.DataSource, targets []*orm.Instrument,
	timeFrames []string, strict bool, startMS, endMS, nowMS int64) *errs.Error {
	jobs, jobErr := seriesDownJobs(sources, timeFrames, strict)
	if jobErr != nil {
		return jobErr
	}
	for _, job := range jobs {
		source, info := job.source, job.info
		closedEnd, err := lastClosedSeriesEnd(info.TimeFrame, endMS, nowMS)
		if err != nil {
			return errs.NewMsg(core.ErrBadConfig, "custom series source=%s: %v", info.Name, err)
		}
		if closedEnd <= startMS {
			continue
		}
		for _, target := range targets {
			sub := &series.DataSub{Source: info.Name, Ins: target, TimeFrame: info.TimeFrame}
			if err := catalog.EnsureSeriesRange(ctx, repo, source, sub, startMS, closedEnd); err != nil {
				return errs.NewMsg(err.Code, "download custom series source=%s pair=%s: %s", info.Name, target.Symbol, err.Short())
			}
			if err := ormSeries.WaitForSeriesCoverageVisible(ctx, repo, info, target.ID, startMS, closedEnd); err != nil {
				return errs.NewMsg(err.Code, "verify custom series source=%s pair=%s: %s", info.Name, target.Symbol, err.Short())
			}
		}
	}
	return nil
}

type seriesDownJob struct {
	source datasource.DataSource
	info   *orm.SeriesInfo
}

// seriesDownJobs pairs every source with the series definition of each requested bar period.
func seriesDownJobs(sources []datasource.DataSource, timeFrames []string, strict bool) ([]seriesDownJob, *errs.Error) {
	jobs := make([]seriesDownJob, 0, len(sources)*max(len(timeFrames), 1))
	for _, source := range sources {
		if len(timeFrames) == 0 {
			jobs = append(jobs, seriesDownJob{source: source, info: source.Info()})
			continue
		}
		for _, tf := range timeFrames {
			info, err := datasource.ResolveSourceSeriesInfo(source, tf)
			if err != nil {
				if strict {
					return nil, errs.NewMsg(core.ErrBadConfig, "custom series source=%s: %s", source.Info().Name, err.Short())
				}
				continue
			}
			jobs = append(jobs, seriesDownJob{source: source, info: info})
		}
	}
	if len(jobs) == 0 {
		return nil, errs.NewMsg(core.ErrBadConfig, "no custom series source has the periods %v", timeFrames)
	}
	return jobs, nil
}

func lastClosedSeriesEnd(timeFrame string, requestedEndMS, nowMS int64) (int64, error) {
	tfSecs, err := utils2.TFToSecSafe(timeFrame)
	if err != nil || tfSecs <= 0 {
		return 0, fmt.Errorf("invalid timeframe %q", timeFrame)
	}
	return utils2.AlignTfMSecs(min(requestedEndMS, nowMS), int64(tfSecs)*1000), nil
}
