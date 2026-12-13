package trader

import (
	"fmt"
	"sync"
	"unsafe"

	"github.com/banbox/banbot/strat/engine"

	"github.com/banbox/banbot/biz/orders"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/derive"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"github.com/banbox/banexg/utils"
	"go.uber.org/zap"
)

type derivedHub struct {
	mu       sync.Mutex
	registry *strat.DerivedRegistry
	streams  []*derivedStream
	legs     map[orm.StreamKey][]derivedLeg
}

type derivedStream struct {
	strat.DerivedRegistration
	aligner *derive.Aligner
}

type derivedLeg struct {
	stream *derivedStream
	index  int
}

func (t *Trader) derivedRegistry() *strat.DerivedRegistry {
	return t.strategyState().DerivedSubscriptions()
}

// lockDerived serializes derived callbacks with normal feed callbacks for the
// same Trader, including callbacks from the live timer.
func (t *Trader) lockDerived() (*derivedHub, *errs.Error) {
	h := (*derivedHub)(t.loadDerivedHub())
	if h == nil {
		if t.derivedRegistry() == nil {
			return nil, nil
		}
		h = &derivedHub{}
		if !t.installDerivedHub(unsafe.Pointer(h)) {
			h = (*derivedHub)(t.loadDerivedHub())
		}
	}
	h.mu.Lock()
	registry := t.derivedRegistry()
	if registry != nil && registry.Collision != "" {
		h.mu.Unlock()
		return nil, errs.NewMsg(core.ErrBadConfig, "%s", registry.Collision)
	}
	if h.registry != registry {
		h.configure(registry)
	}
	return h, nil
}

func (h *derivedHub) configure(registry *strat.DerivedRegistry) {
	previous := make(map[string]*derive.Aligner, len(h.streams))
	for _, stream := range h.streams {
		previous[stream.Sub.ID] = stream.aligner
	}
	h.registry, h.streams, h.legs = registry, nil, nil
	if registry == nil {
		return
	}
	h.legs = make(map[orm.StreamKey][]derivedLeg)
	for _, registered := range registry.Streams {
		sub := registered.Sub
		aligner := previous[sub.ID]
		if aligner == nil {
			aligner = sub.Program.NewAligner(sub.Fill)
		}
		stream := &derivedStream{registered, aligner}
		h.streams = append(h.streams, stream)
		for i, exs := range sub.Legs {
			key := orm.StreamKey{Source: orm.SeriesSourceKline, SID: exs.ID, TimeFrame: sub.Stream.TimeFrame}
			h.legs[key] = append(h.legs[key], derivedLeg{stream, i})
		}
	}
}

func (t *Trader) feedDerived(h *derivedHub, evt *orm.DataSeries) {
	if !evt.Closed {
		return
	}
	key := orm.StreamKey{Source: orm.NormalizeSeriesSource(evt.Source), SID: evt.Sid, TimeFrame: evt.TimeFrame}
	legs := h.legs[key]
	if len(legs) == 0 {
		return
	}
	// Supply every alias of the same physical bar before advancing to the
	// next incoming event. Values are never retained by the aligner.
	row := *evt
	if row.EndMS <= row.TimeMS {
		row.EndMS = row.Ins.Calendar().Bind(int64(utils.TFToSecs(row.TimeFrame)) * 1000).BarEnd(row.TimeMS)
	}
	for _, leg := range legs {
		var out [2]orm.DataSeries
		n, late := leg.stream.aligner.Push(leg.index, &row, &out)
		if late {
			log.Debug("late derived leg", zap.Int32("sid", evt.Sid), zap.Int64("time_ms", evt.TimeMS))
		}
		for i := range out[:n] {
			t.deliverDerived(leg.stream, &out[i])
		}
	}
}

// FlushDerived advances the replay close boundary, or applies live grace
// periods when live is true.
func (t *Trader) FlushDerived(visibleMS int64, live bool) *errs.Error {
	h, err := t.lockDerived()
	if err != nil || h == nil {
		return err
	}
	defer h.mu.Unlock()
	for _, stream := range h.streams {
		boundary := visibleMS
		if live {
			wait := stream.Sub.WaitMS
			if wait == 0 {
				wait = core.DelayBatchMS
			}
			// Live reception timestamps are nonnegative. Avoid underflow
			// for a grace period larger than the current epoch offset.
			if boundary < wait {
				continue
			}
			boundary -= wait
		}
		var row orm.DataSeries
		if stream.aligner.Flush(boundary, &row) {
			t.deliverDerived(stream, &row)
		}
	}
	return nil
}

func (t *Trader) deliverDerived(stream *derivedStream, row *orm.DataSeries) {
	sub := stream.Sub
	row.Source, row.Sid, row.TimeFrame, row.Ins = sub.Stream.Source, sub.Stream.SID, sub.Stream.TimeFrame, sub.Symbol
	accounts := orders.ExecutionAccountConfigs(t.runtime)
	for _, consumer := range stream.Consumers {
		account, job := consumer.Account, consumer.Job
		if cfg := accounts[account]; cfg != nil && cfg.NoTrade || engine.Of(job).PairRemovalPending() {
			continue
		}
		t.bindJobRuntime(job)
		fields := deliverDataOnlyJob(job, row, sub.Symbol, strat.DataRoleDerived)
		if fields != nil && job.Strat.BatchInfo && job.Strat.OnBatchInfos != nil {
			key := fmt.Sprintf("%s_%s_%s_derived_%d", row.TimeFrame, account, job.Strat.Name, row.EndMS)
			symbol := fmt.Sprintf("%s:%d:%s", job.Ins.Symbol, row.Sid, job.TimeFrame)
			tfMS := int64(utils.TFToSecs(row.TimeFrame)) * 1000
			t.BatchState().AddTask(key, symbol, &strat.JobEnv{Job: job, Env: fields.BarEnv(), Data: fields, Sid: row.Sid, Symbol: symbol},
				tfMS, t.TimeMS()+core.DelayBatchMS)
		}
	}
}
