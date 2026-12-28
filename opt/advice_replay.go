package opt

import (
	"bytes"
	"cmp"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/biz/aientry"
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
	Mode       string        `json:"mode"`
	File       string        `json:"file"`
	FileHash   string        `json:"file_hash"`
	Records    int           `json:"records"`
	Models     []string      `json:"models"`
	OnMiss     string        `json:"on_miss"`
	RecordedMS [2]int64      `json:"recorded_ms"` // first and last time the postures of the recording cover
	CoveredMS  [][2]int64    `json:"covered_ms"`  // the times in between with a posture of any policy and instrument
	Entries    AdviceEntries `json:"entries"`
	// Proposals is set when the run answers AI-proposed entries.
	Proposals *AdviceProposals `json:"proposals,omitempty"`
	// Reviews is set when the run applies the reviews of single orders (ai_advice.review.apply).
	Reviews *AdviceReviews `json:"reviews,omitempty"`
	// ReviewsIgnored counts the reviews of single orders in a recording whose reviews the run does not apply.
	ReviewsIgnored int   `json:"reviews_ignored"`
	Views          int   `json:"views"`         // reads of JobFacts.Advice by covered policies
	ViewGaps       int   `json:"view_gaps"`     // the ones in a hole of the recording
	ViewMisses     int   `json:"view_misses"`   // reads of JobFacts.Advice at a time the recording does not cover
	FirstMissMS    int64 `json:"first_miss_ms"` // 0 = none
	// BeforeModelCutoff is set when a model entry of the recording has a knowledge_cutoff: true means that replayed
	// time lies before it, so the model may have known what happened next.
	BeforeModelCutoff *bool         `json:"before_model_cutoff,omitempty"`
	LatencyMS         AdviceLatency `json:"latency_ms"`
}

// AdviceEntries counts what the gate answered to new entries.
type AdviceEntries struct {
	Hit    int `json:"hit"`  // a posture was in force
	Gap    int `json:"gap"`  // the recording has a hole here, the entry was refused
	Miss   int `json:"miss"` // the time lies outside the recording
	Passed int `json:"passed"`
	Scaled int `json:"scaled"` // made smaller and queued
	// ScaledRefused is an entry made smaller and then refused below the minimum order; rejectCounts has its reason.
	ScaledRefused int            `json:"scaled_refused"`
	Blocked       int            `json:"blocked"` // gaps and misses included
	ByReason      map[string]int `json:"by_reason"`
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
	cfg        *config.AIAdviceConfig
	recording  *advice.Replay
	records    []advice.Record
	confidence map[string]float64 // by record ID
	fail       func(*errs.Error)
	reviews    *reviewReplay // nil unless review.apply, see advice_review.go

	mu       sync.Mutex
	coverage map[adviceSubject][]adviceSpan
	report   AdviceReport
	// AI-proposed entries, see advice_propose.go
	proposals map[string]*proposalReplayed // by ticket
	used      map[string]bool              // keys of the recorded proposals a question found
	asked     int
	window    aientry.Window // the newest tickets of the jobs
	recorded  int            // proposal records in the recording
	// answered finds the record of a proposal; a test replaces it with a model that records
	answered func(engine.ProposalQuestion, advice.Point, advice.Snapshot, advice.Frozen, advice.Bounds) (advice.Record, advice.Match)
}

// noPosture reports a run without a posture source: entries pass and the recording needs no posture.
func (a *adviceReplay) noPosture() bool {
	return a.cfg.PostureSource() == config.PostureOff && a.cfg.ActsOnEntries()
}

type adviceSubject struct{ policy, instrument string }

// adviceSpan is a recorded time [from, to): a posture was in force, or its question failed.
type adviceSpan struct {
	from, to int64
	failed   bool
}

// bindAdvice prepares ai_advice for a backtest. Mode replay binds the recording; shadow and paper leave the run as it
// is with mode off, which finishAdvice reports.
func (b *BackTestLite) bindAdvice(deps *biz.RuntimeDeps) *errs.Error {
	cfg := deps.ConfigView()
	if cfg.AdviceMode() != config.AdviceReplay {
		return nil
	}
	for _, check := range []func() error{cfg.ValidateAdviceReplay, cfg.ValidateAdviceEngines} {
		if err := check(); err != nil {
			return errs.New(core.ErrBadConfig, err)
		}
	}
	port, err := loadAdviceReplay(deps.Config.ParsePath(cfg.AIAdvice.Replay.File), cfg)
	if err != nil {
		return errs.NewMsg(core.ErrBadConfig, "ai_advice.replay.file: %v", err)
	}
	port.fail = b.setRunError
	if err := deps.Strategies.BindAdvice(config.AdviceReplay, port); err != nil {
		return errs.New(core.ErrBadConfig, err)
	}
	if port.reviews != nil {
		if err := deps.Strategies.BindReview(config.AdviceReplay, port); err != nil {
			return errs.New(core.ErrBadConfig, err)
		}
	}
	b.advice = port
	return nil
}

func loadAdviceReplay(path string, cfg *config.Config) (*adviceReplay, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	recording, err := advice.LoadReplay(bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	a := &adviceReplay{cfg: cfg.AIAdvice, recording: recording, records: recording.Records(),
		confidence: map[string]float64{}, coverage: map[adviceSubject][]adviceSpan{}}
	a.report = AdviceReport{Mode: config.AdviceReplay, File: filepath.Base(path), FileHash: hashBytes(data), Records: len(a.records),
		Models: []string{}, OnMiss: a.cfg.MissAction(), Entries: AdviceEntries{ByReason: map[string]int{}}}
	if a.cfg.Review.Apply {
		if err := a.loadReviews(); err != nil {
			return nil, err
		}
	}
	var latency []int64
	for _, rec := range a.records {
		review := rec.Kind == advice.KindEntry || rec.Kind == advice.KindExit
		if review && a.reviews == nil {
			a.report.ReviewsIgnored++
		}
		if rec.Kind == advice.KindPropose {
			a.recorded++
		}
		if rec.Kind != advice.KindPosture && !(rec.Kind == advice.KindPropose && a.cfg.Propose.Enabled) && !(review && a.reviews != nil) {
			continue
		}
		if rec.Model != "" && !slices.Contains(a.report.Models, rec.Model) {
			a.report.Models = append(a.report.Models, rec.Model)
		}
		if rec.Kind != advice.KindPosture {
			continue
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
	if a.cfg.Propose.Enabled {
		a.proposals, a.used, a.report.Proposals = map[string]*proposalReplayed{}, map[string]bool{}, &AdviceProposals{}
		a.answered = func(_ engine.ProposalQuestion, pt advice.Point, _ advice.Snapshot, f advice.Frozen, _ advice.Bounds) (advice.Record, advice.Match) {
			return a.recording.Proposal(pt, f)
		}
	}
	slices.Sort(a.report.Models)
	var spans []adviceSpan
	if !a.noPosture() {
		spans = postureSpans(a.records, func(advice.Record) bool { return true })
		if len(spans) == 0 {
			return nil, fmt.Errorf("%s holds no posture", a.report.File)
		}
		a.report.RecordedMS = [2]int64{spans[0].from, spans[len(spans)-1].to}
	}
	for _, s := range spans {
		if !s.failed {
			a.report.CoveredMS = append(a.report.CoveredMS, [2]int64{s.from, s.to})
		}
	}
	a.report.LatencyMS = latencyOf(latency)
	return a, nil
}

// maxFailedReach is how long after the last sign of the recorder a failed question still counts as its work when the
// recording has no posture to tell the pace by.
const maxFailedReach = advice.MaxPostureTTL

// postureSpans are the times the posture records of a subject speak for, in order. An answer speaks from becoming
// visible until it expires. A failed question speaks for the moment it was asked, and only when it was asked no
// later than the longest posture lifetime after the time before it: one far away from everything else says nothing
// about the time in between, and must not stretch the recording over it.
func postureSpans(records []advice.Record, of func(advice.Record) bool) []adviceSpan {
	var spans []adviceSpan
	reach := int64(0)
	for _, rec := range records {
		if rec.Kind != advice.KindPosture || !of(rec) {
			continue
		}
		if rec.Status == advice.StatusOK {
			spans = append(spans, adviceSpan{from: rec.VisibleAtMS, to: rec.ExpiresAtMS})
			reach = max(reach, rec.ExpiresAtMS-rec.VisibleAtMS)
		} else if rec.AskedMS > 0 {
			spans = append(spans, adviceSpan{from: rec.AskedMS, to: rec.AskedMS + 1, failed: true})
		}
	}
	if reach == 0 {
		reach = maxFailedReach.Milliseconds()
	}
	slices.SortFunc(spans, func(a, b adviceSpan) int { return cmp.Or(cmp.Compare(a.from, b.from), cmp.Compare(a.to, b.to)) })
	var out []adviceSpan
	for _, s := range spans {
		last := len(out) - 1
		switch {
		case last >= 0 && s.failed && s.from < out[last].to: // asked while a posture was in force
		case last >= 0 && !s.failed && !out[last].failed && s.from <= out[last].to:
			out[last].to = max(out[last].to, s.to)
		default:
			out = append(out, s)
		}
	}
	// from the postures outwards, failures count only while each connects to the one before
	first := max(0, slices.IndexFunc(out, func(s adviceSpan) bool { return !s.failed }))
	last := first
	for i, s := range out {
		if !s.failed {
			last = i
		}
	}
	for first > 0 && out[first].from-out[first-1].to <= reach {
		first--
	}
	for last+1 < len(out) && out[last+1].from-out[last].to <= reach {
		last++
	}
	return out[min(first, len(out)):min(last+1, len(out))]
}

func latencyOf(ms []int64) AdviceLatency {
	if len(ms) == 0 {
		return AdviceLatency{}
	}
	slices.Sort(ms)
	at := func(q float64) int64 { return ms[int(q*float64(len(ms)-1)+0.5)] }
	return AdviceLatency{Count: len(ms), P50: at(0.5), P90: at(0.9), Max: ms[len(ms)-1]}
}

// spans are the recorded times of a subject.
func (a *adviceReplay) spans(sub adviceSubject) []adviceSpan {
	spans, ok := a.coverage[sub]
	if !ok {
		spans = postureSpans(a.records, func(rec advice.Record) bool {
			return rec.Policy == sub.policy && (rec.Instrument == sub.instrument || rec.Instrument == advice.AllInstruments)
		})
		a.coverage[sub] = spans
	}
	return spans
}

// How a time relates to the recording.
type adviceMatch uint8

const (
	adviceMiss adviceMatch = iota // outside the recording
	adviceGap                     // inside it without a posture in force
	adviceHit
)

// posture returns what the recording says at nowMS. The record is the one that limits the side the most, or with side
// "" both sides.
func (a *adviceReplay) posture(sub adviceSubject, side string, nowMS int64) (v strat.AdviceView, recordID string, match adviceMatch) {
	spans := a.spans(sub)
	if len(spans) == 0 || nowMS < spans[0].from || nowMS >= spans[len(spans)-1].to {
		if a.report.FirstMissMS == 0 {
			a.report.FirstMissMS = nowMS
		}
		if a.cfg.MissAction() == config.AdviceMissError {
			a.fail(missError(sub, spans, nowMS))
		}
		return strat.AdviceView{}, "", adviceMiss
	}
	rec, state := a.recording.PostureAtSide(sub.policy, sub.instrument, side, nowMS)
	if state != advice.PostureActive {
		return strat.AdviceView{}, "", adviceGap
	}
	v = strat.AdviceView{Active: true, AllowLong: rec.Verdict.AllowLong, AllowShort: rec.Verdict.AllowShort,
		Confidence: a.confidence[rec.ID], VisibleMS: rec.VisibleAtMS, ExpiresMS: rec.ExpiresAtMS}
	for _, side := range []string{advice.SideLong, advice.SideShort} {
		if scale, usable := rec.Verdict.Scale(side); usable {
			v.Scale = scale
		}
	}
	return v, rec.ID, adviceHit
}

func missError(sub adviceSubject, spans []adviceSpan, nowMS int64) *errs.Error {
	text := func(ms int64) string { return time.UnixMilli(ms).UTC().Format("2006-01-02 15:04:05Z") }
	recorded := "nothing is recorded for it"
	if len(spans) > 0 {
		recorded = fmt.Sprintf("the recording covers %s to %s", text(spans[0].from), text(spans[len(spans)-1].to))
	}
	return errs.NewMsg(core.ErrBadConfig, "ai_advice replay: policy %s, %s needs a posture at %s, but %s; shorten the time range, export a longer recording or set ai_advice.replay.on_miss: block",
		sub.policy, sub.instrument, text(nowMS), recorded)
}

// GateEntry implements engine.AdvicePort.
func (a *adviceReplay) GateEntry(ask engine.AdviceAsk, req *strat.EnterReq) strat.AdviceGate {
	gate := a.gateEntry(ask)
	if a.reviews != nil && ask.Proposal == "" {
		a.nameReview(ask, req, &gate)
	}
	return gate
}

func (a *adviceReplay) gateEntry(ask engine.AdviceAsk) strat.AdviceGate {
	entryID := ""
	if ask.Proposal != "" {
		entryID = proposalEntry + ask.Proposal
	}
	if !a.cfg.AppliesTo(ask.Policy) || a.noPosture() {
		return strat.AdviceGate{Act: strat.AdvicePass, Ratio: 1, EntryID: entryID}
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	view, id, match := a.posture(adviceSubject{ask.Policy, ask.Instrument}, advice.SideOf(ask.Short), ask.NowMS)
	count := &a.report.Entries
	gate := view.Gate(ask.Short)
	gate.RecordID, gate.EntryID = id, entryID
	switch match {
	case adviceHit:
		count.Hit++
	case adviceGap:
		count.Gap++
	default:
		count.Miss++
		gate = strat.AdviceGate{Act: strat.AdviceBlock, Reason: strat.RejectAdviceMiss, EntryID: entryID}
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
func (a *adviceReplay) View(sub engine.AdviceSubject) (strat.AdviceView, bool) {
	if !a.cfg.AppliesTo(sub.Policy) || a.noPosture() {
		return strat.AdviceView{}, false
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	view, _, match := a.posture(adviceSubject{sub.Policy, sub.Instrument}, "", sub.NowMS)
	a.report.Views++
	switch match {
	case adviceMiss:
		a.report.ViewMisses++
	case adviceGap:
		a.report.ViewGaps++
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
	if rep.Proposals != nil {
		counts := *rep.Proposals
		counts.Unused = b.advice.unusedProposals(b.StartMS, b.EndMS)
		rep.Proposals = &counts
	}
	if b.advice.reviews != nil {
		counts := b.advice.reviewCounts(b.StartMS, b.EndMS)
		rep.Reviews = &counts
	}
	b.advice.mu.Unlock()
	for _, n := range b.reportRuntimeDeps().Strategies.AdviceScaledRefusals() {
		rep.Entries.ScaledRefused += n
	}
	rep.Entries.Scaled -= rep.Entries.ScaledRefused
	applied := slices.DeleteFunc(slices.Clone(b.advice.records), func(r advice.Record) bool {
		review := r.Kind == advice.KindEntry || r.Kind == advice.KindExit
		return r.Kind != advice.KindPosture && !(r.Kind == advice.KindPropose && rep.Proposals != nil) && !(review && rep.Reviews != nil)
	})
	rep.BeforeModelCutoff = beforeCutoff(applied, cfg, max(b.StartMS, rep.RecordedMS[0]))
	if rep.Proposals == nil && b.advice.recorded > 0 {
		b.addDistortion(DistortionWarning{Code: DistAdviceProposalsIgnored, Severity: SevHigh,
			Message:   fmt.Sprintf("the recording holds %d AI entry proposals, but ai_advice.propose.enabled is false: none was applied, so this is not the recorded run", b.advice.recorded),
			MessageZh: fmt.Sprintf("录制中有 %d 条 AI 开仓提议，但 ai_advice.propose.enabled 为 false：均未应用，结果不是录制时的运行", b.advice.recorded),
			Detail:    map[string]any{"records": b.advice.recorded}})
	}
	if r := rep.Reviews; r != nil && r.Miss+r.Drifted+r.Unused > 0 {
		b.addDistortion(DistortionWarning{Code: DistAdviceReviewDiverged, Severity: SevMedium,
			Message:   fmt.Sprintf("the replayed reviews are not those of the recorded run: %d entries had no recorded review, %d reviews found another price or ended otherwise, %d recorded ones were never used", r.Miss, r.Drifted, r.Unused),
			MessageZh: fmt.Sprintf("回放的复核与录制时的运行不一致：%d 笔开仓没有录制的复核，%d 条复核遇到不同价格或结果不同，%d 条录制未被用到", r.Miss, r.Drifted, r.Unused),
			Detail:    map[string]any{"misses": r.Miss, "drifted": r.Drifted, "unused": r.Unused}})
	}
	if p := rep.Proposals; p != nil && p.Miss > 0 {
		b.addDistortion(DistortionWarning{Code: DistAdviceProposalMiss, Severity: SevHigh,
			Message:   fmt.Sprintf("%d AI entry proposals were not in the recording and opened nothing: the strategy, its facts or the data differ from the recorded run", p.Miss),
			MessageZh: fmt.Sprintf("%d 次 AI 开仓提议不在录制中，未开仓：策略、其 facts 或数据与录制时不同", p.Miss),
			Detail:    map[string]any{"misses": p.Miss, "firstMissMS": rep.FirstMissMS}})
	}
	if p := rep.Proposals; p != nil && p.Unused > 0 {
		b.addDistortion(DistortionWarning{Code: DistAdviceProposalUnused, Severity: SevMedium,
			Message:   fmt.Sprintf("%d recorded AI entry proposals were never asked for by this run: the backtest reached other bars with other positions than the recorded run, so its entries are not those of that run", p.Unused),
			MessageZh: fmt.Sprintf("录制中的 %d 条 AI 开仓提议在本次回测中从未被提问：回测在各根 K 线上的持仓状态与录制时不同，开仓结果与录制时的运行并不一致", p.Unused),
			Detail:    map[string]any{"unused": p.Unused}})
	}
	if rep.BeforeModelCutoff != nil && *rep.BeforeModelCutoff {
		b.addDistortion(DistortionWarning{Code: DistAdviceBeforeCutoff, Severity: SevHigh,
			Message:   "the replayed time lies before the knowledge cutoff of a model that answered: it may have known what happened next, so the result says nothing about its judgement",
			MessageZh: "回放区间早于作答模型的知识截止日期：模型可能已经知道后来的行情，结果不能说明其判断能力",
			Detail:    map[string]any{"models": rep.Models}})
	}
	if e := rep.Entries; e.Gap+rep.ViewGaps > 0 {
		// a strategy that reads the posture first does not try to enter in a hole, so either share alone can be zero
		entryShare, viewShare := shareOf(e.Gap, e.Hit+e.Gap+e.Miss), shareOf(rep.ViewGaps, rep.Views)
		b.addDistortion(DistortionWarning{Code: DistAdviceReplayGaps, Severity: SevHigh,
			Message:   fmt.Sprintf("the recording has holes: %d entries (%.1f%%) were refused in them and %d reads of the posture (%.1f%%) found none. Questions failed, the recorder was off, or records are missing", e.Gap, entryShare*100, rep.ViewGaps, viewShare*100),
			MessageZh: fmt.Sprintf("录制中有空档：%d 笔开仓（%.1f%%）因此被拒，%d 次姿态读取（%.1f%%）落空。提问失败、录制程序未运行，或记录缺失", e.Gap, entryShare*100, rep.ViewGaps, viewShare*100),
			Detail:    map[string]any{"entryGaps": e.Gap, "entryShare": entryShare, "viewGaps": rep.ViewGaps, "viewShare": viewShare, "share": max(entryShare, viewShare)}})
	}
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

func shareOf(part, all int) float64 {
	if all == 0 {
		return 0
	}
	return float64(part) / float64(all)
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
