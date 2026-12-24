package opt

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/llm/advice"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banbot/strat/engine"
	"github.com/banbox/banexg/errs"
	"go.uber.org/zap"
)

// AdviceFile is the report file of a backtest that replayed a recording.
const AdviceFile = "advice.json"

// AdviceReport is the content of AdviceFile.
type AdviceReport struct {
	Mode        string        `json:"mode"`
	File        string        `json:"file"`
	FileHash    string        `json:"file_hash"`
	Records     int           `json:"records"`
	Models      []string      `json:"models"`
	OnMiss      string        `json:"on_miss"`
	RecordedMS  [2]int64      `json:"recorded_ms"` // first and last time the postures of the recording cover
	Entries     AdviceEntries `json:"entries"`
	ViewMisses  int           `json:"view_misses"`   // reads of JobFacts.Advice at a time the recording does not cover
	FirstMissMS int64         `json:"first_miss_ms"` // 0 = none
	// BeforeModelCutoff is set when a model entry of the recording has a knowledge_cutoff: true means that replayed
	// time lies before it, so the model may have known what happened next.
	BeforeModelCutoff *bool         `json:"before_model_cutoff,omitempty"`
	LatencyMS         AdviceLatency `json:"latency_ms"`
}

// AdviceEntries counts what the gate answered to new entries. An entry it made smaller can still be refused below the
// minimum order; the report's rejectCounts has those.
type AdviceEntries struct {
	Hit      int            `json:"hit"`  // the recording covers the time
	Miss     int            `json:"miss"` // it does not
	Passed   int            `json:"passed"`
	Scaled   int            `json:"scaled"`
	Blocked  int            `json:"blocked"` // misses included
	ByReason map[string]int `json:"by_reason"`
}

// AdviceLatency is the time from asking to a visible answer of the recorded postures. It is not added to any fill.
type AdviceLatency struct {
	Count int   `json:"count"`
	P50   int64 `json:"p50"`
	P90   int64 `json:"p90"`
	Max   int64 `json:"max"`
}

// adviceReplay is the engine.AdvicePort of a backtest: it applies the recorded postures on the run's clock.
type adviceReplay struct {
	state      *engine.State
	cfg        *config.AIAdviceConfig
	recording  *advice.Replay
	records    []advice.Record
	confidence map[string]float64 // by record ID
	fail       func(*errs.Error)

	mu       sync.Mutex
	coverage map[adviceSubject]adviceSpan
	report   AdviceReport
}

type adviceSubject struct{ policy, instrument string }

// adviceSpan is the recorded time [from, to); empty when nothing was recorded.
type adviceSpan struct{ from, to int64 }

func (s adviceSpan) covers(ms int64) bool { return ms >= s.from && ms < s.to }

func (s adviceSpan) add(from, to int64) adviceSpan {
	if s.to <= s.from {
		return adviceSpan{from, to}
	}
	return adviceSpan{min(s.from, from), max(s.to, to)}
}

// bindAdvice prepares ai_advice for a backtest. Mode replay binds the recording; shadow and paper leave the run as it
// is with mode off, which finishAdvice reports.
func (b *BackTestLite) bindAdvice(deps *biz.RuntimeDeps) *errs.Error {
	cfg := deps.ConfigView()
	if cfg.AdviceMode() != config.AdviceReplay {
		return nil
	}
	if err := cfg.ValidateAdviceReplay(); err != nil {
		return errs.New(core.ErrBadConfig, err)
	}
	port, err := loadAdviceReplay(deps.Config.ParsePath(cfg.AIAdvice.Replay.File), cfg, deps.Strategies)
	if err != nil {
		return errs.NewMsg(core.ErrBadConfig, "ai_advice.replay.file: %v", err)
	}
	port.fail = b.setRunError
	deps.Strategies.SetAdvicePort(port)
	b.advice = port
	return nil
}

func loadAdviceReplay(path string, cfg *config.Config, state *engine.State) (*adviceReplay, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	recording, err := advice.LoadReplay(bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	a := &adviceReplay{state: state, cfg: cfg.AIAdvice, recording: recording, records: recording.Records(),
		confidence: map[string]float64{}, coverage: map[adviceSubject]adviceSpan{}}
	a.report = AdviceReport{Mode: config.AdviceReplay, File: filepath.Base(path), FileHash: hashBytes(data), Records: len(a.records),
		Models: []string{}, OnMiss: a.cfg.MissAction(), Entries: AdviceEntries{ByReason: map[string]int{}}}
	var span adviceSpan
	var latency []int64
	for _, rec := range a.records {
		if rec.Kind != advice.KindPosture {
			continue
		}
		if rec.Model != "" && !slices.Contains(a.report.Models, rec.Model) {
			a.report.Models = append(a.report.Models, rec.Model)
		}
		if s, ok := recordedSpan(rec); ok {
			span = span.add(s.from, s.to)
		}
		if rec.Status == advice.StatusOK {
			latency = append(latency, rec.VisibleAtMS-rec.AskedMS)
			answer, _, err := rec.Apply(advice.Bounds{})
			if err != nil {
				return nil, fmt.Errorf("record %s: %w", rec.ID, err)
			}
			a.confidence[rec.ID] = answer.Confidence
		}
	}
	if span.to <= span.from {
		return nil, fmt.Errorf("%s holds no posture", a.report.File)
	}
	slices.Sort(a.report.Models)
	a.report.RecordedMS = [2]int64{span.from, span.to}
	a.report.LatencyMS = latencyOf(latency)
	return a, nil
}

// recordedSpan is the time a posture record speaks for: an answer from becoming visible until it expires, a failed
// question the moment it was asked.
func recordedSpan(rec advice.Record) (adviceSpan, bool) {
	if rec.Kind != advice.KindPosture {
		return adviceSpan{}, false
	}
	if rec.Status == advice.StatusOK {
		return adviceSpan{rec.VisibleAtMS, rec.ExpiresAtMS}, rec.ExpiresAtMS > rec.VisibleAtMS
	}
	return adviceSpan{rec.AskedMS, rec.AskedMS + 1}, rec.AskedMS > 0
}

func latencyOf(ms []int64) AdviceLatency {
	if len(ms) == 0 {
		return AdviceLatency{}
	}
	slices.Sort(ms)
	at := func(q float64) int64 { return ms[int(q*float64(len(ms)-1)+0.5)] }
	return AdviceLatency{Count: len(ms), P50: at(0.5), P90: at(0.9), Max: ms[len(ms)-1]}
}

// covered is the time between the first and the last posture record of a subject. A time inside it without a posture
// in force is a gap of the recording run and refuses entries as it did then.
func (a *adviceReplay) covered(sub adviceSubject) adviceSpan {
	span, ok := a.coverage[sub]
	if !ok {
		for _, rec := range a.records {
			if rec.Policy != sub.policy || rec.Instrument != sub.instrument && rec.Instrument != advice.AllInstruments {
				continue
			}
			if s, ok := recordedSpan(rec); ok {
				span = span.add(s.from, s.to)
			}
		}
		a.coverage[sub] = span
	}
	return span
}

// posture returns what the recording says at nowMS; ok is false at a time it does not cover.
func (a *adviceReplay) posture(sub adviceSubject, nowMS int64) (v strat.AdviceView, recordID string, ok bool) {
	span := a.covered(sub)
	if !span.covers(nowMS) {
		if a.report.FirstMissMS == 0 {
			a.report.FirstMissMS = nowMS
		}
		if a.cfg.MissAction() == config.AdviceMissError {
			a.fail(missError(sub, span, nowMS))
		}
		return strat.AdviceView{}, "", false
	}
	rec, state := a.recording.PostureAt(sub.policy, sub.instrument, nowMS)
	if state != advice.PostureActive {
		return strat.AdviceView{}, "", true
	}
	v = strat.AdviceView{Active: true, AllowLong: rec.Verdict.AllowLong, AllowShort: rec.Verdict.AllowShort,
		Confidence: a.confidence[rec.ID], VisibleMS: rec.VisibleAtMS, ExpiresMS: rec.ExpiresAtMS}
	for _, side := range []string{advice.SideLong, advice.SideShort} {
		if scale, usable := rec.Verdict.Scale(side); usable {
			v.Scale = scale
		}
	}
	return v, rec.ID, true
}

func missError(sub adviceSubject, span adviceSpan, nowMS int64) *errs.Error {
	text := func(ms int64) string { return time.UnixMilli(ms).UTC().Format("2006-01-02 15:04:05Z") }
	recorded := "nothing is recorded for it"
	if span.to > span.from {
		recorded = fmt.Sprintf("the recording covers %s to %s", text(span.from), text(span.to))
	}
	return errs.NewMsg(core.ErrBadConfig, "ai_advice replay: policy %s, %s needs a posture at %s, but %s; shorten the time range, export a longer recording or set ai_advice.replay.on_miss: block",
		sub.policy, sub.instrument, text(nowMS), recorded)
}

// GateEntry implements engine.AdvicePort.
func (a *adviceReplay) GateEntry(job *strat.StratJob, req *strat.EnterReq, _ strat.AdviceEntry) strat.AdviceGate {
	policy, instrument := a.state.AdviceSubject(job)
	if !a.cfg.AppliesTo(policy) {
		return strat.AdviceGate{Act: strat.AdvicePass}
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	view, id, ok := a.posture(adviceSubject{policy, instrument}, job.NowMS())
	count := &a.report.Entries
	gate := strat.AdviceGate{Act: strat.AdviceBlock, Reason: strat.RejectAdviceMiss}
	if ok {
		count.Hit++
		gate = view.Gate(req.Short)
		gate.RecordID = id
	} else {
		count.Miss++
	}
	switch gate.Act {
	case strat.AdvicePass:
		count.Passed++
	case strat.AdviceScale:
		count.Scaled++
	default:
		count.Blocked++
		count.ByReason[gate.Reason]++
	}
	return gate
}

// View implements engine.AdvicePort.
func (a *adviceReplay) View(job *strat.StratJob) (strat.AdviceView, bool) {
	policy, instrument := a.state.AdviceSubject(job)
	if !a.cfg.AppliesTo(policy) {
		return strat.AdviceView{}, false
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	view, _, ok := a.posture(adviceSubject{policy, instrument}, job.NowMS())
	if !ok {
		a.report.ViewMisses++
	}
	return view, true
}

// finishAdvice says in the report what advice did to the run and writes AdviceFile.
func (b *BackTest) finishAdvice() {
	cfg := b.runConfig()
	mode := cfg.AdviceMode()
	if mode == config.AdviceOff {
		return
	}
	if b.advice == nil {
		b.addDistortion(DistortionWarning{Code: DistAdviceNotApplied, Severity: SevLow,
			Message:   fmt.Sprintf("ai_advice mode %s does not act in a backtest: no AI took part in this result, which is the one of mode off", mode),
			MessageZh: fmt.Sprintf("ai_advice 的 %s 模式在回测中不生效：AI 未参与本次回测，结果等同于 off", mode),
			Detail:    map[string]any{"mode": mode}})
		return
	}
	b.advice.mu.Lock()
	rep := b.advice.report
	b.advice.mu.Unlock()
	rep.BeforeModelCutoff = beforeCutoff(b.advice.records, cfg, max(b.StartMS, rep.RecordedMS[0]))
	if misses := rep.Entries.Miss + rep.ViewMisses; misses > 0 {
		b.addDistortion(DistortionWarning{Code: DistAdviceReplayPartial, Severity: SevHigh,
			Message:   fmt.Sprintf("the replayed recording does not cover the whole run: %d entries were refused only for that and %d reads of the posture found nothing, so this is not a result of the recorded AI", rep.Entries.Miss, rep.ViewMisses),
			MessageZh: fmt.Sprintf("回放的录制没有覆盖整个回测：%d 笔开仓仅因此被拒，%d 次姿态读取落空，结果不能代表录制时的 AI", rep.Entries.Miss, rep.ViewMisses),
			Detail:    map[string]any{"entryMisses": rep.Entries.Miss, "viewMisses": rep.ViewMisses, "firstMissMS": rep.FirstMissMS, "recordedFromMS": rep.RecordedMS[0], "recordedToMS": rep.RecordedMS[1]}})
	}
	if b.mode != ModeFull || b.OutDir == "" {
		return
	}
	data, err := json.MarshalIndent(rep, "", "  ")
	if err == nil {
		err = os.WriteFile(filepath.Join(b.OutDir, AdviceFile), append(data, '\n'), 0o644)
	}
	if err != nil {
		b.Logger().Error("write "+AdviceFile+" fail", zap.Error(err))
	}
}

// addDistortion adds a warning in the order of DetectDistortions.
func (r *BTResult) addDistortion(w DistortionWarning) {
	r.DistortionWarnings = append(r.DistortionWarnings, w)
	sortDistortions(r.DistortionWarnings)
}

// beforeCutoff reports whether fromMS lies before the knowledge cutoff of a model that answered, nil when no
// configured entry of the recording has one.
func beforeCutoff(records []advice.Record, cfg *config.Config, fromMS int64) *bool {
	var latest int64
	for _, rec := range records {
		model, err := cfg.GetLLMModel(rec.ModelEntry)
		if err != nil || model == nil || model.KnowledgeCutoff == "" {
			continue
		}
		if day, err := time.Parse(time.DateOnly, model.KnowledgeCutoff); err == nil {
			latest = max(latest, day.UnixMilli())
		}
	}
	if latest == 0 {
		return nil
	}
	before := fromMS < latest
	return &before
}
