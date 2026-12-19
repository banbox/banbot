package engine

import (
	"fmt"
	"sort"
)

// WarnNegStopParam is the code of the warning for a negative stop-loss / take-profit threshold.
const WarnNegStopParam = "NEG_STOP_PARAM"

// ParamWarning is a parameter the run accepted in a corrected form (NEG_STOP_PARAM: a negative stop / take-profit
// threshold used by its absolute value). Count is how many times it was met.
type ParamWarning struct {
	Code    string `json:"code"`
	Message string `json:"message"`
	Count   int    `json:"count"`
}

// AddParamWarning records one correction of a run parameter; equal (code, message) pairs are merged.
func (s *State) AddParamWarning(code, message string) {
	if s == nil {
		return
	}
	s.paramWarnMu.Lock()
	defer s.paramWarnMu.Unlock()
	if s.paramWarns == nil {
		s.paramWarns = make(map[string]*ParamWarning)
	}
	key := code + "|" + message
	if w := s.paramWarns[key]; w != nil {
		w.Count++
		return
	}
	s.paramWarns[key] = &ParamWarning{Code: code, Message: message, Count: 1}
}

// ParamWarnings lists the recorded corrections, ordered by code then message.
func (s *State) ParamWarnings() []ParamWarning {
	if s == nil {
		return nil
	}
	s.paramWarnMu.Lock()
	defer s.paramWarnMu.Unlock()
	out := make([]ParamWarning, 0, len(s.paramWarns))
	for _, w := range s.paramWarns {
		out = append(out, *w)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Code != out[j].Code {
			return out[i].Code < out[j].Code
		}
		return out[i].Message < out[j].Message
	})
	return out
}

// NegStopMessage is the text of a NEG_STOP_PARAM warning.
func NegStopMessage(name string, value float64) string {
	return fmt.Sprintf("%s=%v is negative: its absolute value %v is used (0 disables it)", name, value, -value)
}
