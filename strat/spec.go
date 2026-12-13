package strat

import (
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/banbox/banbot/core"
)

// Timeframe is a timeframe name such as "1m", "15m", "1h" or "1d".
type Timeframe = string

// WsKind names a websocket push type a job can subscribe to.
type WsKind = string

const (
	// WsKline subscribes live (possibly unfinished) K-lines; they arrive as DataRoleLive.
	WsKline WsKind = core.WsSubKLine
	// WsDepth subscribes order books; they arrive as DataRoleDepth.
	WsDepth WsKind = core.WsSubDepth
	// WsTrade subscribes trade batches; they arrive as DataRoleTrades.
	WsTrade WsKind = core.WsSubTrade
)

// WsSub is one websocket subscription of a strategy. Pairs names the instruments, an empty list is the job's own
// instrument; `_cur_` also means the job's own instrument.
type WsSub struct {
	Kind  WsKind   `json:"kind"`
	Pairs []string `json:"pairs,omitempty"`
}

// Refine selects the order matching timeframe of a strategy: a fixed timeframe (RefineTo), a number of equal
// parts of the run timeframe (RefineSplit) or a range of parts (RefineRange). The zero value means no refinement.
// A run_policy `refine_tf` in the config takes priority over it.
type Refine struct {
	TF  Timeframe `json:"tf,omitempty"`
	Min int       `json:"min,omitempty"`
	Max int       `json:"max,omitempty"`
}

// RefineTo matches orders on a fixed timeframe such as "5m".
func RefineTo(tf Timeframe) Refine { return Refine{TF: tf} }

// RefineSplit matches orders on the run timeframe divided into n equal parts (1h with 4 gives 15m).
func RefineSplit(n int) Refine { return Refine{Min: n, Max: n} }

// RefineRange matches orders on the common timeframe that divides the run timeframe into min..max parts.
func RefineRange(min, max int) Refine { return Refine{Min: min, Max: max} }

// IsZero reports whether no refinement is declared.
func (r Refine) IsZero() bool { return r.TF == "" && r.Min <= 0 && r.Max <= 0 }

// Selector converts the value to the `refine_tf` selector used by the runtime and config: a timeframe name, an
// integer, or "min-max"; nil when zero.
func (r Refine) Selector() any {
	switch {
	case r.TF != "":
		return r.TF
	case r.Min > 0 && r.Max > r.Min:
		return fmt.Sprintf("%d-%d", r.Min, r.Max)
	case r.Min > 0:
		return r.Min
	}
	return nil
}

// ParseRefine converts a `refine_tf` selector (string or number) to a Refine; ok is false for other values.
func ParseRefine(v any) (r Refine, ok bool) {
	switch t := v.(type) {
	case nil:
		return Refine{}, true
	case int:
		return RefineSplit(t), true
	case float64:
		return RefineSplit(int(t)), true
	case string:
		t = strings.TrimSpace(t)
		if t == "" {
			return Refine{}, true
		}
		if last := t[len(t)-1]; last >= 'A' {
			return RefineTo(t), true
		}
		lo, hi, found := strings.Cut(t, "-")
		a, err1 := strconv.Atoi(lo)
		if err1 != nil {
			return Refine{}, false
		}
		if !found {
			return RefineSplit(a), true
		}
		b, err2 := strconv.Atoi(hi)
		if err2 != nil {
			return Refine{}, false
		}
		return RefineRange(a, b), true
	}
	return Refine{}, false
}

// Clone returns a copy that shares no slice with the original.
func (s Spec) Clone() Spec {
	s.WsSubs = slices.Clone(s.WsSubs)
	for i := range s.WsSubs {
		s.WsSubs[i].Pairs = slices.Clone(s.WsSubs[i].Pairs)
	}
	s.RunTimeFrames = slices.Clone(s.RunTimeFrames)
	s.Outputs = slices.Clone(s.Outputs)
	return s
}

// Validate checks the declarative fields that need no runtime: websocket kinds and the refine selector.
func (s Spec) Validate() error {
	for _, sub := range s.WsSubs {
		if _, ok := core.WsSubMap[sub.Kind]; !ok {
			return fmt.Errorf("%s: WsSubs kind %q is invalid", s.Name, sub.Kind)
		}
	}
	if s.RefineTF.Max > 0 && s.RefineTF.Max < s.RefineTF.Min {
		return fmt.Errorf("%s: RefineTF range %d-%d is empty", s.Name, s.RefineTF.Min, s.RefineTF.Max)
	}
	return nil
}
