package strat

import (
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/strat/refusal"
)

// noteRefusal records a refused entry of the job when the host records refusals.
func (s *StratJob) noteRefusal(req *EnterReq, code, msg string) {
	rec, ok := s.host().(refusal.Recorder)
	if !ok || !rec.RecordsRefusals() || req.Tag == core.EnterTagUserOpen {
		return
	}
	r := refusal.Refusal{TimeMS: s.NowMS(), Account: s.Account, TimeFrame: s.TimeFrame, Short: req.Short, Tag: req.Tag, Code: code, Msg: msg}
	if s.Ins != nil {
		r.Pair = s.Ins.Symbol
	}
	if s.Strat != nil {
		r.Strategy = s.Strat.Name
	}
	rec.NoteRefusal(r)
}
