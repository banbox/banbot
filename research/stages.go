package research

import (
	"context"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"time"
)

type StageStatus struct {
	Status   string     `json:"status"`
	Started  *time.Time `json:"started_at,omitempty"`
	Finished *time.Time `json:"finished_at,omitempty"`
	Note     string     `json:"note,omitempty"`
	Evidence []string   `json:"evidence,omitempty"`
}

type StageEvent struct {
	Stage  string    `json:"stage"`
	Action string    `json:"action"`
	At     time.Time `json:"at"`
	Note   string    `json:"note,omitempty"`
}

type StageState struct {
	SchemaVersion int                    `json:"schema_version"`
	Stages        map[string]StageStatus `json:"stages"`
	History       []StageEvent           `json:"history"`
}

var blockedReason = regexp.MustCompile(`^B[1-5]\b`)

func stageEvidence(stage string) []string {
	switch stage {
	case "conversion":
		return []string{"conversion.md", "workspace/strategy.go"}
	case "compile":
		return []string{"workspace/" + BinaryName(), "compile.log"}
	case "backtest":
		return []string{"backtest.md"}
	case "optimize":
		return []string{"experiment.json", "matrix.json"}
	case "report":
		return []string{"report.md", "metrics.json", "audit.json", "suspicion.json", "report-evidence.md"}
	}
	return nil
}

func (r *Run) Stages() (StageState, error) {
	var state StageState
	err := r.readJSON("stages.json", &state)
	if err != nil {
		return state, err
	}
	if state.SchemaVersion != 1 || len(state.Stages) != len(stages) {
		return state, fmt.Errorf("invalid stages.json")
	}
	for _, stage := range stages {
		if !slices.Contains([]string{"pending", "running", "failed", "blocked", "done"}, state.Stages[stage].Status) {
			return state, fmt.Errorf("invalid %s state", stage)
		}
	}
	return state, nil
}

func (r *Run) requireFiles(files []string) error {
	for _, name := range files {
		info, err := r.root.Stat(name)
		if err != nil || !info.Mode().IsRegular() || (name != "compile.log" && info.Size() == 0) {
			return fmt.Errorf("missing evidence %s", name)
		}
	}
	return nil
}

// SaveStageText publishes narrative evidence without exposing general-purpose file writes.
func (r *Run) SaveStageText(ctx context.Context, stage, content string) error {
	file := map[string]string{"conversion": "conversion.md", "compile": "compile.log", "backtest": "backtest.md", "report": "report.md"}[stage]
	if file == "" {
		return fmt.Errorf("no narrative evidence file for %s", stage)
	}
	return r.mutate(ctx, func() error {
		state, err := r.Stages()
		if err != nil {
			return err
		}
		active := state.Stages[stage].Status == "running"
		blockReport := stage == "report" && state.Stages["conversion"].Status == "running"
		if !active && !blockReport {
			return fmt.Errorf("start or reopen %s before saving its text", stage)
		}
		return r.save(file, []byte(content))
	})
}

func (r *Run) Stage(ctx context.Context, stage, action, note string) (StageState, error) {
	var state StageState
	index := slices.Index(stages, stage)
	if index < 0 {
		return state, fmt.Errorf("unknown stage %q", stage)
	}
	err := r.mutate(ctx, func() error {
		protocol, err := r.Protocol()
		if err != nil {
			return err
		}
		p := protocol.Protocol
		if !p.stageEnabled(stage) {
			return fmt.Errorf("%s is disabled by the protocol", stage)
		}
		state, err = r.Stages()
		if err != nil {
			return err
		}
		for _, previous := range stages[:index] {
			if p.stageEnabled(previous) && state.Stages[previous].Status != "done" {
				return fmt.Errorf("%s: finish %s first", stage, previous)
			}
		}
		current := state.Stages[stage]
		now := time.Now().UTC()
		switch action {
		case "start":
			if current.Status == "done" {
				return fmt.Errorf("%s: use reopen to revisit a completed stage", stage)
			}
			current = StageStatus{Status: "running", Started: &now}
		case "reopen":
			if current.Status == "pending" || strings.TrimSpace(note) == "" {
				return fmt.Errorf("reopen needs a started stage and a reason")
			}
			for _, next := range stages[index+1:] {
				state.Stages[next] = StageStatus{Status: "pending"}
			}
			current = StageStatus{Status: "running", Started: &now}
		case "done", "failed", "blocked":
			if current.Status != "running" {
				return fmt.Errorf("%s: start it first", stage)
			}
			switch action {
			case "done":
				current.Evidence = stageEvidence(stage)
				if err := r.requireFiles(current.Evidence); err != nil {
					return err
				}
				if err := r.checkStageEvidence(ctx, stage, protocol); err != nil {
					return err
				}
			case "failed":
				if strings.TrimSpace(note) == "" {
					return fmt.Errorf("failed requires a reason")
				}
			case "blocked":
				if !blockedReason.MatchString(note) {
					return fmt.Errorf("blocked requires a B1–B5 reason")
				}
				if err := r.requireFiles([]string{"conversion.md", "report.md"}); err != nil {
					return err
				}
			}
			current.Status, current.Finished, current.Note = action, &now, note
		default:
			return fmt.Errorf("unknown stage action %q", action)
		}
		state.Stages[stage] = current
		state.History = append(state.History, StageEvent{stage, action, now, note})
		return r.saveJSON("stages.json", state)
	})
	return state, err
}
