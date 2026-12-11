package biz

// Scenarios that run the REAL data path in front of the back-test engine: raw bars go into a data.SeriesFeeder
// (read-time adjustment, re-anchoring at an ex-date or a roll, warm-up replay, adjustment events), whose callback
// is Trader.FeedDataSeries; LocalOrderMgr and the account ledger consume the events the feeder emits through the
// strategy state. Stored data (raw history, adj_factors, corp_action) is served by data.FeederSource.

import (
	"math"
	"testing"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// scnFeed is a feeder in front of a scenario's trader.
type scnFeed struct {
	env *scnEnv
	ins *orm.Instrument
	f   *data.SeriesFeeder
	raw []*orm.DataSeries // stored raw history of the instrument, ascending
}

// attachFeeder puts a feeder for the scenario instrument idx in front of the trader. history is the stored raw
// bar history (what the warm-up reads), line the stored factor line, actions the stored corporate actions.
func (e *scnEnv) attachFeeder(idx int, line *orm.FactorLine, mode int, actions []*orm.CorpAction, history []scnBar, envEnd func(*orm.DataSeries)) *scnFeed {
	e.t.Helper()
	ins := e.setup.Instruments[idx]
	sf := &scnFeed{env: e, ins: ins}
	for _, bar := range history {
		sf.raw = append(sf.raw, e.rawRow(ins, bar))
	}
	src := data.FeederSource{
		Line: line, Mode: mode,
		Warm: func(tf string, endMS int64, limit int) ([]*orm.DataSeries, *errs.Error) {
			var rows []*orm.DataSeries
			for _, row := range sf.raw {
				if row.TimeMS+e.tfMS <= endMS {
					rows = append(rows, row)
				}
			}
			if limit > 0 && len(rows) > limit {
				rows = rows[len(rows)-limit:]
			}
			return rows, nil
		},
		Actions: func(sid int32, exMS int64) ([]*orm.CorpAction, error) {
			var out []*orm.CorpAction
			for _, a := range actions {
				if a.Sid == sid && a.ExMS == exMS {
					out = append(out, a)
				}
			}
			return out, nil
		},
	}
	feeder, err := data.NewSourceSeriesFeeder(e.deps.DataDeps(), ins, []string{e.setup.TF}, src, func(evt *orm.DataSeries) {
		if ferr := e.trader.FeedDataSeries(evt); ferr != nil {
			if e.feedErrs != nil {
				e.feedErrs(ferr)
				return
			}
			e.t.Fatalf("trader rejected %s@%d: %v", ins.Symbol, evt.TimeMS, ferr)
		}
	})
	if err != nil {
		e.t.Fatal(err)
	}
	feeder.OnEnvEnd = func(evt *orm.DataSeries) {
		if envEnd != nil {
			envEnd(evt)
			return
		}
		e.trader.OnEnvEnd(evt)
	}
	sf.f = feeder
	return sf
}

// rawRow builds the stored raw row of a scenario bar.
func (e *scnEnv) rawRow(ins *orm.Instrument, bar scnBar) *orm.DataSeries {
	if bar.O == 0 {
		bar.O, bar.H, bar.L = bar.C, bar.C, bar.C
	}
	start := e.ms(bar.At)
	row := orm.NewDataSeriesFromKline(ins, e.setup.TF, &banexg.Kline{Time: start, Open: bar.O, High: bar.H, Low: bar.L, Close: bar.C,
		Volume: 1e9, Quote: bar.C * 1e9}, nil, true, true)
	row.EndMS = start + e.tfMS
	for k, v := range bar.Values {
		row.Values[k] = v
	}
	return row
}

// warm replays the stored history before the run, as the engine does at the start of a back-test.
func (s *scnFeed) warm(at string, num int) {
	s.env.t.Helper()
	s.env.trader.SetTimeMS(s.env.ms(at))
	if _, _, err := s.f.WarmTfs(s.env.ms(at), map[string]int{s.env.setup.TF: num}, nil); err != nil {
		s.env.t.Fatal(err)
	}
}

// feed delivers one raw closed bar through the feeder.
func (s *scnFeed) feed(bar scnBar) {
	s.env.t.Helper()
	row := s.env.rawRow(s.ins, bar)
	if _, err := s.f.Feed(s.env.tfMS, []*orm.DataSeries{row}); err != nil {
		s.env.t.Fatalf("feed %s@%s: %v", s.ins.Symbol, bar.At, err)
	}
	s.raw = append(s.raw, row) // stored once it has closed: later warm-up reads see it
}

func (s *scnFeed) feedWith(bar scnBar, do func(*scnEnv)) {
	s.env.t.Helper()
	prev := s.env.script
	s.env.script = func(job *strat.StratJob) {
		if prev != nil {
			prev(job)
		}
		if !job.IsWarmUp && do != nil {
			do(s.env)
		}
	}
	s.feed(bar)
	s.env.script = prev
}

func scnNear(t *testing.T, name string, got, want, tol float64) {
	t.Helper()
	if math.IsNaN(got) || math.Abs(got-want) > tol {
		t.Errorf("%s = %v, want %v (tol %v)", name, got, want, tol)
	}
}

var _ = core.AdjFront
