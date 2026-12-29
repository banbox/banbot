package strat

import (
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/strat/refusal"
	"github.com/banbox/banexg/errs"
)

// noteRefusal records a refused entry of the job when the host records refusals.
func (s *StratJob) noteRefusal(req *EnterReq, code, msg string) {
	rec, ok := s.host().(refusal.Recorder)
	if !ok || !rec.RecordsRefusals() || req.Tag == core.EnterTagUserOpen {
		return
	}
	r := refusal.Refusal{TimeMS: s.NowMS(), Account: s.Account, TimeFrame: s.TimeFrame, Short: req.Short, Tag: req.Tag, Code: code, Msg: msg}
	if req.adviceRecord != "" {
		r.Msg, r.AdviceRecordID = "", req.adviceRecord
	}
	if s.Ins != nil {
		r.Pair = s.Ins.Symbol
	}
	if s.Strat != nil {
		r.Strategy = s.Strat.Name
	}
	rec.NoteRefusal(r)
}

// noteOpenError records a request OpenOrder rejected with an error; the error itself is returned unchanged.
func (s *StratJob) noteOpenError(req *EnterReq, err *errs.Error) {
	rec, ok := s.host().(refusal.Recorder)
	if !ok || !rec.RecordsRefusals() || req == nil || s.IsWarmUp() {
		return
	}
	if err == openDisabledErr {
		s.noteRefusal(req, refusal.OpenDisabled, "")
		return
	}
	s.noteRefusal(req, refusal.InvalidRequest, err.Short())
}
