package engine

import (
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banexg/errs"
)

// Actions of TfScoreMiss.
const (
	// TfScoreDropped: the pair's K-line score is below min_tf_score for every candidate timeframe; it got no job.
	TfScoreDropped = "dropped"
	// TfScoreKept: the score is below min_tf_score, but the pair is a named member of a fixed pool and the policy
	// has a single timeframe, so scoring chose nothing and the pair got its job anyway.
	TfScoreKept = "kept_fixed_pool"
)

// TfScoreMiss is one pair of one policy whose K-line score fell below the policy's min_tf_score: the score of
// every candidate timeframe and the threshold they were compared with.
type TfScoreMiss struct {
	Policy     string             `json:"policy"`
	Symbol     string             `json:"symbol"`
	MinTfScore float64            `json:"minTfScore"`
	Scores     map[string]float64 `json:"scores"` // by timeframe; empty = no stored bars to score
	Action     string             `json:"action"`
}

// TfScoreReport lists the pairs below min_tf_score of the last job load and how many pairs got a job; the
// back-test report (detail.json tfScoreMisses) and the "no pairs to run" error carry it.
type TfScoreReport struct {
	Misses []TfScoreMiss
	// Admitted is the number of pairs with a job after the last load; Loads counts the loads so far.
	Admitted, Loads int
}

// NoPairsToRun reports the first load of a run that left no pair with a job while scoring removed some.
func (r TfScoreReport) NoPairsToRun() bool {
	return r.Loads == 1 && r.Admitted == 0 && r.Dropped() > 0
}

// Dropped counts the pairs without a job.
func (r TfScoreReport) Dropped() int {
	n := 0
	for _, m := range r.Misses {
		if m.Action == TfScoreDropped {
			n++
		}
	}
	return n
}

// Error is the typed failure of a run whose pairs the K-line score all removed: ErrBadConfig naming min_tf_score
// and the score of every pair and timeframe. nil when scoring removed nothing.
func (r TfScoreReport) Error() *errs.Error {
	if r.Dropped() == 0 {
		return nil
	}
	lines := make([]string, 0, len(r.Misses))
	for _, m := range r.Misses {
		if m.Action != TfScoreDropped {
			continue
		}
		lines = append(lines, fmt.Sprintf("%s/%s: %s (min_tf_score %.3g)", m.Policy, m.Symbol, scoreText(m.Scores), m.MinTfScore))
	}
	return errs.NewMsg(core.ErrBadConfig, "no pairs to run: %d pairs were removed by the K-line score, which is below min_tf_score for every candidate "+
		"timeframe (set run_policy[].min_tf_score: 0 to keep them): %s", len(lines), strings.Join(lines, "; "))
}

func scoreText(scores map[string]float64) string {
	if len(scores) == 0 {
		return "no stored bars"
	}
	parts := make([]string, 0, len(scores))
	for _, tf := range slices.Sorted(maps.Keys(scores)) {
		parts = append(parts, fmt.Sprintf("%s=%.3f", tf, scores[tf]))
	}
	return strings.Join(parts, " ")
}

// TfScoreReport returns the score report of the last job load.
func (s *State) TfScoreReport() TfScoreReport {
	if s == nil {
		return TfScoreReport{}
	}
	s.tfScoreMu.Lock()
	defer s.tfScoreMu.Unlock()
	rep := TfScoreReport{Admitted: s.tfScoreAdmitted, Loads: s.tfScoreLoads}
	for _, polID := range slices.Sorted(maps.Keys(s.tfScoreMiss)) {
		misses := s.tfScoreMiss[polID]
		for _, sid := range slices.Sorted(maps.Keys(misses)) {
			rep.Misses = append(rep.Misses, misses[sid])
		}
	}
	return rep
}

// recordTfScoreMisses replaces the misses of one policy by those of its latest load.
func (s *State) recordTfScoreMisses(polID string, misses map[int32]TfScoreMiss) {
	s.tfScoreMu.Lock()
	defer s.tfScoreMu.Unlock()
	if s.tfScoreMiss == nil {
		s.tfScoreMiss = make(map[string]map[int32]TfScoreMiss)
	}
	if len(misses) == 0 {
		delete(s.tfScoreMiss, polID)
		return
	}
	s.tfScoreMiss[polID] = misses
}

func (s *State) setTfScoreAdmitted(n int) {
	s.tfScoreMu.Lock()
	s.tfScoreAdmitted = n
	s.tfScoreLoads++
	s.tfScoreMu.Unlock()
}
