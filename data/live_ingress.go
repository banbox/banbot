package data

import (
	"sync"

	"github.com/banbox/banbot/data/pipeline"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// The live ingress is the stage between the spider messages the watcher routes and the feeders. It only does what
// is specific to a live socket:
//
//   - assemble: the spider pushes closed bars of its own timeframe (1m); the bars a feeder consumes are those of
//     the finest timeframe it subscribes, which may be longer. The assembly is a pipeline.BarAssembler, the type
//     the feeders use for every timeframe, so a hole in the stream is recovered and an open bucket is held the
//     same way as in a back-test.
//   - gate: updates of a bar that is still open (Interval < TFSecs) are admitted by pipeline.OpenBarGate, the
//     live-only approximate-completion strategy.
//
// Everything after it (adjustment, aggregation to the other timeframes, enrichment, callbacks) is the feeder,
// shared with the back-test. The assembly stays in front of the typed revision gate (acceptRevisionRows) and the
// stored-field enrichment because both work on bars of the subscription's timeframe.

// ingressSlot is the live ingress state of one instrument.
type ingressSlot struct {
	// lock orders feeder ingress: it is taken before dispatch, so socket arrival order is feeder order.
	lock sync.Mutex
	gate pipeline.OpenBarGate // guarded by lock

	asmMu sync.Mutex
	asm   *pipeline.BarAssembler // guarded by asmMu
	job   *WatchJob              // the registration asm was built for
}

func (p *LiveProvider) ingressSlot(sid int32) *ingressSlot {
	if v, ok := p.ingress.Load(sid); ok {
		return v.(*ingressSlot)
	}
	v, _ := p.ingress.LoadOrStore(sid, &ingressSlot{})
	return v.(*ingressSlot)
}

// assembleSource turns a message of spider source bars into the message of the bars the feeder of the
// instrument consumes: bars of the watched timeframe that the source bars completed. It returns nil when none
// completed (the open bucket is kept) or the stream could not be assembled. Messages that are not source bars
// (updates of an open bar, bars handed in by other means) pass unchanged.
func (p *LiveProvider) assembleSource(exs *orm.Instrument, msg *SeriesMsg) *SeriesMsg {
	if msg.Stream != "ohlcv" || p.SeriesWatcher == nil {
		return msg
	}
	job := p.GetJob("ohlcv", exs.ID)
	if job == nil || job.Ins == nil {
		return nil
	}
	slot := p.ingressSlot(exs.ID)
	slot.asmMu.Lock()
	defer slot.asmMu.Unlock()
	asm := slot.asm
	if asm == nil || slot.job != job {
		// a new registration (the pair was unwatched and watched again) starts from its own cursor
		asm = pipeline.New(job.TimeFrame)
		asm.SubNextMS = job.Since
		slot.asm, slot.job = asm, job
	}
	env := &barEnv{deps: p.deps, exs: job.Ins}
	if hold, ok := p.getHolder(exs.ID); ok {
		// a hole is recovered from the same source as the feeder behind the ingress reads
		if f := seriesFeederOf(hold); f != nil {
			env.readGap = f.readGap
		}
	}
	srcMS := int64(msg.TFSecs * 1000)
	rows := msg.Rows
	if msg.TFSecs >= asm.TFSecs {
		// bars of the watched timeframe or longer need no assembly; the hole check keeps the cursor current
		subEndMS := job.Ins.Calendar().NextBar(srcMS, rows[len(rows)-1].TimeMS)
		if _, err := asm.FillLacks(env, msg.TFSecs, rows[0].TimeMS, subEndMS); err != nil {
			log.Error("fillLacks fail", zap.String("pair", job.Symbol), zap.Error(err))
			return nil
		}
		return msg
	}
	agg, lastDone, _, err := asm.Feed(env, rows, srcMS, 0, false, pipeline.Policy{})
	if err != nil {
		log.Error("build series fail", zap.String("pair", job.Symbol), zap.Error(err))
		return nil
	}
	finishes := asm.Settle(agg, lastDone)
	if len(finishes) == 0 {
		return nil
	}
	out := *msg
	out.TFSecs, out.Interval, out.Rows = asm.TFSecs, asm.TFSecs, finishes
	return &out
}
