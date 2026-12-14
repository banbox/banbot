package strat

import (
	"fmt"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/fin"
)

// FinSub declares a point-in-time view of a fundamentals statement in OnDataSubs.
//
// statement is fin.FinIncome, FinBalance, FinCashflow or FinValuation. period selects the view: "" is the
// default (the latest published fiscal report; the daily snapshot for valuation), fin.FinPeriodTTM,
// FinPeriodAnnual and FinPeriodQuarter the others. fields are the figures the strategy reads: standard
// dictionary names or any field the source publishes; none = the statement's standard fields.
//
// The returned subscription targets the job's own instrument; set Ins (or use StratJob.Feeds().RefFin) to read
// another one. The view is read with StratJob.Feeds().Fin (typed, allocation-free) or StratJob.Data (the same report
// as a DataFields: the figures plus period_end, period, currency and pub_ms). It needs no data source and no
// warm-up: at any event the view holds the report that was public at the end time of that event.
//
// An unknown statement or a view the statement does not have is a declaration error and panics.
func FinSub(statement, period string, fields ...string) *DataSub {
	source := fin.FinSource(statement, period)
	if _, _, ok := fin.ParseFinSource(source); !ok || source == "" {
		panic(fmt.Sprintf("FinSub: statement %q has no view %q (statements %v, views of a statement %v or %q)",
			statement, period, fin.FinStatements(), fin.FinPeriods(statement), fin.FinPeriodReport))
	}
	return &DataSub{Source: source, TimeFrame: fin.FinTimeFrame, Frequency: orm.FrequencyEvent, Fields: fields}
}

// RefFin is FinSub for another instrument of the job's venue ("" or "_cur_" = the job's own): symbol is
// resolved like the symbol of RefKlineSub. The referenced instrument needs no K-line subscription.
func (v JobFeeds) RefFin(symbol, statement, period string, fields ...string) *DataSub {
	s := v.j
	sub := FinSub(statement, period, fields...)
	if s != nil {
		sub.Ins = s.resolveRefExSymbol(symbol, true)
	}
	return sub
}

// IsFinSub reports whether a subscription is a point-in-time fundamentals view.
func IsFinSub(sub *DataSub) bool {
	return sub != nil && fin.IsFinSource(sub.Source)
}

// CollectFinSubs returns the fundamentals views a job declared in OnDataSubs, each bound to its instrument (the
// job's own when the declaration names none) and with its canonical source. They are not part of
// CollectDataSubs: that list is the feed plan of a job (streams to backfill, warm up and replay), and a
// point-in-time view has no feed.
func CollectFinSubs(job *StratJob) []*DataSub {
	if job == nil || job.Strat == nil || job.Strat.OnDataSubs == nil {
		return nil
	}
	symbols := job.effectiveSymbols()
	var out []*DataSub
	for _, sub := range job.Strat.OnDataSubs(job) {
		if bound := bindFinSub(symbols, job, sub); bound != nil {
			out = append(out, bound)
		}
	}
	return out
}

// bindFinSub returns the bound form of a fundamentals view declaration, nil for any other subscription and for
// a view without an instrument.
func bindFinSub(symbols *catalog.Catalog, job *StratJob, sub *DataSub) *DataSub {
	if !IsFinSub(sub) {
		return nil
	}
	statement, period, _ := fin.ParseFinSource(sub.Source)
	ins := sub.Ins
	if ins == nil {
		ins = job.Ins
	}
	if canonical := canonicalDataSubSymbol(symbols, ins); canonical != nil {
		ins = canonical
	}
	if ins == nil || ins.ID <= 0 {
		return nil
	}
	return &DataSub{
		Source:    fin.FinSource(statement, period),
		Ins:       ins,
		TimeFrame: fin.FinTimeFrame,
		Frequency: orm.FrequencyEvent,
		Fields:    orm.MergeSeriesFields(sub.Fields),
	}
}
