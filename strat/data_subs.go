package strat

import (
	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	ormFin "github.com/banbox/banbot/orm/fin"
)

func CollectDataSubs(job *StratJob) []*DataSub {
	if job != nil && job.rtSymbols() != nil {
		return CollectDataSubsWithSymbolState(job.rtSymbols(), job)
	}
	return CollectDataSubsWithSymbolState(nil, job)
}

func canonicalDataSubSymbol(symbols *ormCatalog.Catalog, exs *orm.Instrument) *orm.Instrument {
	if exs == nil {
		return nil
	}
	if symbols == nil {
		// Without a symbol state there is no catalog to canonicalize against.
		return exs
	}
	canonical := symbols.Get(exs.Scope, exs.Symbol)
	if canonical == nil || (exs.ID > 0 && canonical.ID != exs.ID) {
		return nil
	}
	return canonical
}

// CollectDataSubsWithSymbolState resolves pair-info symbols from the supplied state.
func CollectDataSubsWithSymbolState(symbols *ormCatalog.Catalog, job *StratJob) []*DataSub {
	return collectDataSubs(symbols, job, nil)
}

// collectDataSubs is CollectDataSubsWithSymbolState; with fin it also returns the point-in-time fundamentals
// views of the same OnDataSubs call (see CollectFinSubs), which are not part of the feed subscriptions.
func collectDataSubs(symbols *ormCatalog.Catalog, job *StratJob, fin *[]*DataSub) []*DataSub {
	if job == nil || job.Strat == nil {
		return nil
	}
	var out []*DataSub
	if job.Strat.OnPairInfos != nil {
		for _, sub := range job.Strat.OnPairInfos(job) {
			if sub == nil {
				continue
			}
			exs := canonicalDataSubSymbol(symbols, job.Ins)
			if sub.Pair != "" && sub.Pair != "_cur_" {
				if symbols == nil {
					continue
				}
				var self *orm.Instrument
				if job.Ins != nil {
					self = job.Ins
				}
				exs = resolveRefInstrument(symbols, self, sub.Pair, sub.Market)
				if exs == nil {
					continue
				}
			}
			if symbols != nil && exs == nil {
				continue
			}
			out = append(out, &DataSub{
				Source:       orm.SeriesSourceKline,
				Ins:          exs,
				TimeFrame:    sub.TimeFrame,
				WarmupNum:    sub.WarmupNum,
				Fields:       orm.NormalizeSeriesFields(orm.SeriesSourceKline, nil),
				SeriesFields: nil,
			})
		}
	}
	if job.Strat.OnDataSubs != nil {
		var hidden []*DataSub
		for _, sub := range job.Strat.OnDataSubs(job) {
			if sub == nil {
				continue
			}
			if sub.Source == orm.SeriesSourceDerived {
				if job.Ins == nil {
					out = append(out, sub) // policy timeframe discovery has no trading symbol
					continue
				}
				bound, legs, err := JobEngine{job}.ExpandDerivedSub(sub)
				if err != nil {
					panic(err)
				}
				out = append(out, bound)
				hidden = append(hidden, legs...)
				continue
			}
			if ormFin.IsFinSource(sub.Source) {
				// a point-in-time view has no feed
				if fin != nil {
					if bound := bindFinSub(symbols, job, sub); bound != nil {
						*fin = append(*fin, bound)
					}
				}
				continue
			}
			exs := sub.Ins
			if exs == nil {
				exs = job.Ins
			}
			exs = canonicalDataSubSymbol(symbols, exs)
			if exs == nil {
				continue
			}
			source := orm.NormalizeSeriesSource(sub.Source)
			seriesFields := orm.MergeSeriesFields(sub.SeriesFields)
			fields := orm.NormalizeSeriesFields(source, sub.Fields)
			// Explicit default/all projections must remain declarations until the
			// catalog expands the source schema before unioning subscriptions.
			if sub.Projection == orm.ProjectionDefault || sub.Projection == orm.ProjectionAll {
				fields = nil
			}
			if len(sub.SeriesFields) > 0 {
				if sub.Projection == "" || sub.Projection == orm.ProjectionSelected {
					fields = orm.MergeSeriesFields(fields, seriesFields)
				}
			}
			out = append(out, &DataSub{
				Source:       source,
				Ins:          exs,
				TimeFrame:    sub.TimeFrame,
				WarmupNum:    sub.WarmupNum,
				Fields:       fields,
				SeriesFields: seriesFields,
				Frequency:    sub.Frequency,
				Projection:   sub.Projection,
			})
		}
		if len(hidden) > 0 {
			kline := make(map[orm.StreamKey]*DataSub)
			for _, sub := range out {
				if sub.Source == orm.SeriesSourceKline && sub.Ins != nil {
					kline[sub.Key()] = sub
				}
			}
			for _, leg := range hidden {
				key := leg.Key()
				if sub := kline[key]; sub != nil {
					sub.WarmupNum = max(sub.WarmupNum, leg.WarmupNum)
					// Default and all projections retain their declaration;
					// the hidden selected projection adds explicit leg fields.
					if sub.Projection != orm.ProjectionDefault && sub.Projection != orm.ProjectionAll {
						sub.Fields = orm.MergeSeriesFields(sub.Fields, leg.Fields)
						continue
					}
					leg.Hidden = sub.Hidden
				}
				kline[key] = leg
				out = append(out, leg)
			}
		}
	}
	return out
}

// resolveRefInstrument reads a pair name a strategy writes (PairSub) as an instrument: with a market label in that
// market, else in the market of self (the job's own instrument) first, then through the catalog (an ambiguity
// across the runtime's markets resolves to nothing: the strategy must pass the label). nil = unknown.
func resolveRefInstrument(symbols *ormCatalog.Catalog, self *orm.Instrument, name, market string) *orm.Instrument {
	if label, plain := symbols.SplitPairName(name); label != "" {
		market, name = label, plain
	}
	if market != "" {
		ins, _ := symbols.Lookup(name, market)
		return ins
	}
	if self != nil {
		if mkt := symbols.MarketOf(self); mkt != nil {
			if ins, err := symbols.ResolveIn(mkt, name); err == nil {
				return ins
			}
		}
		if ins := symbols.ResolveVenue(symbols.VenueOf(self), name); ins != nil {
			return ins
		}
	}
	ins, _ := symbols.Lookup(name)
	return ins
}
