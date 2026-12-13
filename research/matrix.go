package research

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"reflect"
	"slices"
	"strings"
	"time"
)

type MatrixPlan struct {
	Experiment    *Experiment                 `json:"experiment,omitempty" jsonschema:"Training and holdout windows, candidate exclusions and frozen trial"`
	Trials        []Trial                     `json:"trials,omitempty" jsonschema:"Explicit rows to append to the ordered matrix"`
	Screen        bool                        `json:"screen,omitempty" jsonschema:"Generate default screens from the probe or base config"`
	Base          map[string]any              `json:"base,omitempty" jsonschema:"Optional base trial configuration for screening"`
	Tuning        map[string][]map[string]any `json:"tuning,omitempty" jsonschema:"Trial ID to per-policy parameter objects"`
	Holdout       bool                        `json:"holdout,omitempty" jsonschema:"Generate holdout and stress rows from frozen inputs"`
	PrefixEnd     string                      `json:"prefix_end,omitempty" jsonschema:"End of optional truncated holdout"`
	ReplaceFailed *FailedTrialReplacement     `json:"replace_failed,omitempty" jsonschema:"Archive a terminal failed trial and replace it with a new ID at the same position"`
	Withdraw      *PlannedTrialWithdrawal     `json:"withdraw,omitempty" jsonschema:"Remove one planned trial with no submission or artifacts. Send as a separate plan request."`
}

type FailedTrialReplacement struct {
	ID    string `json:"id" jsonschema:"Terminal failed trial ID"`
	Trial Trial  `json:"trial" jsonschema:"Replacement with a fresh ID in the same phase"`
}

type PlannedTrialWithdrawal struct {
	ID     string `json:"id" jsonschema:"ID of the planned trial to withdraw"`
	Reason string `json:"reason" jsonschema:"Reason recorded in withdrawal history"`
}

type matrixWithdrawal struct {
	At      time.Time `json:"at"`
	Reason  string    `json:"reason"`
	Trial   Trial     `json:"trial"`
	Pending bool      `json:"pending,omitempty"`
}

const matrixWithdrawalFile = "matrix-withdrawals.json"

func (r *Run) matrix() (Experiment, []Trial, error) {
	var e Experiment
	var rows []Trial
	if err := r.readJSON("experiment.json", &e); err != nil && !errors.Is(err, os.ErrNotExist) {
		return e, nil, err
	}
	if err := r.readJSON("matrix.json", &rows); err != nil && !errors.Is(err, os.ErrNotExist) {
		return e, rows, err
	}
	return e, rows, nil
}

func (r *Run) Plan(ctx context.Context, req MatrixPlan) ([]Trial, error) {
	var result []Trial
	err := r.mutate(ctx, func() error {
		state, err := r.Protocol()
		if err != nil {
			return err
		}
		p := state.Protocol
		e, rows, err := r.matrix()
		if err != nil {
			return err
		}
		withdrawals, err := r.matrixWithdrawalHistory(rows)
		if err != nil {
			return err
		}
		if req.Withdraw != nil {
			if req.Experiment != nil || len(req.Trials) != 0 || req.Screen || req.Base != nil || len(req.Tuning) != 0 ||
				req.Holdout || req.PrefixEnd != "" || req.ReplaceFailed != nil {
				return fmt.Errorf("withdraw must be submitted separately")
			}
			result, err = r.withdrawPlanned(rows, withdrawals, *req.Withdraw)
			return err
		}
		if req.ReplaceFailed != nil {
			if req.Experiment != nil || len(req.Trials) != 0 || req.Screen || req.Base != nil || len(req.Tuning) != 0 ||
				req.Holdout || req.PrefixEnd != "" {
				return fmt.Errorf("replace_failed must be submitted separately")
			}
			result, err = r.replaceFailed(p, e, rows, *req.ReplaceFailed)
			return err
		}
		if req.Experiment != nil {
			for _, row := range rows {
				if !reflect.DeepEqual(e.snapshot(row.Phase), req.Experiment.snapshot(row.Phase)) {
					return fmt.Errorf("experiment changes existing %s inputs", row.ID)
				}
				if row.Phase == "tune" && !reflect.DeepEqual(e.ParameterGrid, req.Experiment.ParameterGrid) {
					return fmt.Errorf("parameter grid is frozen after tuning begins")
				}
			}
			e = *req.Experiment
		}
		proposed, err := generateTrials(p, e, rows, req)
		if err != nil {
			return err
		}
		recorded, history, err := r.matrixRecords(rows)
		if err != nil {
			return err
		}
		known := make(map[string]Trial)
		for _, row := range rows {
			known[row.ID] = row
		}
		for id, record := range recorded {
			if !reflect.DeepEqual(known[id], record.Trial) {
				return fmt.Errorf("matrix disagrees with trial %s", id)
			}
		}
		for _, row := range proposed {
			if _, used := history[row.ID]; used {
				return fmt.Errorf("%s: archived trial ID cannot be reused", row.ID)
			}
			if old, ok := known[row.ID]; ok {
				if !reflect.DeepEqual(old, row) {
					return fmt.Errorf("%s: existing trial inputs differ", row.ID)
				}
				continue
			}
			if err := validateTrial(p, e, row, rows); err != nil {
				return fmt.Errorf("%s: %w", row.ID, err)
			}
			rows = append(rows, row)
			known[row.ID] = row
		}
		if len(rows)+len(history) > p.TrialMax {
			return fmt.Errorf("matrix exceeds trial budget %d", p.TrialMax)
		}
		if req.Experiment != nil {
			if err := r.saveJSON("experiment.json", e); err != nil {
				return err
			}
		}
		result = rows
		return r.saveJSON("matrix.json", rows)
	})
	return result, err
}

func (r *Run) matrixWithdrawalHistory(rows []Trial) ([]matrixWithdrawal, error) {
	var history []matrixWithdrawal
	err := r.readJSON(matrixWithdrawalFile, &history)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil || len(history) == 0 || !history[len(history)-1].Pending {
		return history, err
	}
	// The matrix rename commits the withdrawal. Resolve an interrupted write
	// before any subsequent planning can reuse the ID.
	last := &history[len(history)-1]
	if slices.ContainsFunc(rows, func(row Trial) bool { return row.ID == last.Trial.ID }) {
		history = history[:len(history)-1]
	} else {
		last.Pending = false
	}
	return history, r.saveJSON(matrixWithdrawalFile, history)
}

func (r *Run) withdrawPlanned(rows []Trial, history []matrixWithdrawal, req PlannedTrialWithdrawal) ([]Trial, error) {
	reason := strings.TrimSpace(req.Reason)
	if !identifier.MatchString(req.ID) || reason == "" {
		return nil, fmt.Errorf("withdraw requires a valid trial ID and a reason")
	}
	pos := slices.IndexFunc(rows, func(row Trial) bool { return row.ID == req.ID })
	if pos < 0 {
		if len(history) > 0 && history[len(history)-1].Trial.ID == req.ID && history[len(history)-1].Reason == reason {
			return rows, nil
		}
		return nil, fmt.Errorf("trial %q is not in the matrix", req.ID)
	}
	// A preflight record is durable before submission. A missing task ID in
	// that record may mean the task was submitted but its ID was not saved.
	for _, dir := range []string{"trials", "trial_history"} {
		_, err := r.root.Lstat(dir + "/" + req.ID + ".json")
		switch {
		case err == nil:
			return nil, fmt.Errorf("%s: withdraw requires no submission or trial artifacts", req.ID)
		case !errors.Is(err, os.ErrNotExist):
			return nil, err
		}
	}
	history = append(history, matrixWithdrawal{time.Now().UTC(), reason, rows[pos], true})
	if err := r.saveJSON(matrixWithdrawalFile, history); err != nil {
		return nil, err
	}
	rows = slices.Delete(rows, pos, pos+1)
	if err := r.saveJSON("matrix.json", rows); err != nil {
		return nil, err
	}
	history[len(history)-1].Pending = false
	return rows, r.saveJSON(matrixWithdrawalFile, history)
}

func (r *Run) replaceFailed(p Protocol, e Experiment, rows []Trial, req FailedTrialReplacement) ([]Trial, error) {
	active, history, err := r.matrixRecords(rows)
	if err != nil {
		return nil, err
	}
	pos := slices.IndexFunc(rows, func(t Trial) bool { return t.ID == req.ID })
	replacement, err := generateTrials(p, e, rows, MatrixPlan{Trials: []Trial{req.Trial}})
	if err != nil {
		return nil, err
	}
	trial := replacement[0]
	if pos < 0 {
		if _, archived := history[req.ID]; archived && slices.ContainsFunc(rows, func(row Trial) bool { return reflect.DeepEqual(row, trial) }) {
			if err := r.root.Remove("trials/" + req.ID + ".json"); err != nil && !errors.Is(err, os.ErrNotExist) {
				return nil, err
			}
			return rows, nil
		}
		return nil, fmt.Errorf("failed trial %q is not in the matrix", req.ID)
	}
	failed := active[req.ID]
	if !reflect.DeepEqual(failed.Trial, rows[pos]) || failed.TaskID <= 0 || failed.Task.ID != failed.TaskID ||
		!failed.Task.Terminal || failed.Task.Status == taskDone || len(failed.Summary) != 0 {
		return nil, fmt.Errorf("%s: replacement requires a terminal failed task", req.ID)
	}
	if trial.Phase != failed.Phase || slices.ContainsFunc(rows, func(t Trial) bool { return t.ID == trial.ID }) ||
		history[trial.ID].ID != "" {
		return nil, fmt.Errorf("replacement must use a fresh ID in the same phase")
	}
	if req.ID == e.FrozenTrial {
		return nil, fmt.Errorf("clear the failed trial from frozen_trial before replacing it")
	}
	if len(rows)+len(history)+1 > p.TrialMax {
		return nil, fmt.Errorf("replacement exceeds trial budget %d", p.TrialMax)
	}
	rows[pos] = trial
	for i := pos; i < len(rows); i++ {
		if i > pos && active[rows[i].ID].ID != "" {
			return nil, fmt.Errorf("later trial %s already has a submission", rows[i].ID)
		}
		if err := validateTrial(p, e, rows[i], rows[:i]); err != nil {
			return nil, fmt.Errorf("%s: %w", rows[i].ID, err)
		}
	}
	if err := r.root.MkdirAll("trial_history", 0700); err != nil {
		return nil, err
	}
	if err := r.saveJSON("trial_history/"+req.ID+".json", failed); err != nil {
		return nil, err
	}
	if err := r.saveJSON("matrix.json", rows); err != nil {
		return nil, err
	}
	return rows, r.root.Remove("trials/" + req.ID + ".json")
}

func generateTrials(p Protocol, e Experiment, rows []Trial, req MatrixPlan) ([]Trial, error) {
	proposed := slices.Clone(req.Trials)
	for i, row := range proposed {
		if row.Phase == "probe" {
			if _, ok := row.Config["bt_slippage_bps"]; !ok {
				row.Config = maps.Clone(row.Config)
				if row.Config == nil {
					return nil, fmt.Errorf("%s: probe configuration is required", row.ID)
				}
				row.Config["bt_slippage_bps"] = p.ProbeSlippageBPS
				proposed[i] = row
			}
		}
	}
	if req.Screen {
		base := req.Base
		if base == nil {
			for _, row := range rows {
				if row.Phase == "screen" || (row.Phase == "probe" && base == nil) {
					base = row.Config
				}
			}
		}
		if _, err := policies(base); err != nil {
			return nil, err
		}
		eligible, err := e.eligible(p)
		if err != nil {
			return nil, err
		}
		for _, tf := range eligible {
			cfg := editPolicies(base, func(_ int, policy map[string]any) {
				delete(policy, "params")
				delete(policy, "pair_params")
				policy["run_timeframes"] = []any{tf}
			})
			cfg["time_start"], cfg["time_end"] = e.TrainStart, e.TrainEnd
			proposed = append(proposed, Trial{"screen-" + tf, "screen", cfg})
		}
	}
	if len(req.Tuning) > 0 {
		var base map[string]any
		for _, row := range rows {
			tf, _ := row.timeframe()
			if row.Phase == "screen" && tf == e.SelectedTimeframe {
				base = row.Config
				break
			}
		}
		pol, err := policies(base)
		if err != nil {
			return nil, fmt.Errorf("complete the selected default screen before generating tuning trials")
		}
		for _, id := range slices.Sorted(maps.Keys(req.Tuning)) {
			params := req.Tuning[id]
			if len(params) != len(pol) {
				return nil, fmt.Errorf("%s: supply one parameter object per policy", id)
			}
			cfg := editPolicies(base, func(i int, policy map[string]any) {
				if len(params[i]) > 0 {
					policy["params"] = params[i]
				}
			})
			proposed = append(proposed, Trial{id, "tune", cfg})
		}
	}
	if req.Holdout || req.PrefixEnd != "" {
		var base map[string]any
		for _, row := range rows {
			if row.ID == e.FrozenTrial {
				base = maps.Clone(row.Config)
				break
			}
		}
		if base == nil {
			return nil, fmt.Errorf("select a frozen training trial")
		}
		base["time_start"], base["time_end"] = e.HoldoutStart, e.HoldoutEnd
		if req.Holdout {
			proposed = append(proposed, Trial{"holdout", "holdout", base})
			if p.permits("stress") {
				for i, bps := range p.StressBPS {
					cfg := maps.Clone(base)
					cfg["bt_slippage_bps"] = bps
					proposed = append(proposed, Trial{fmt.Sprintf("stress-%d", i+1), "stress", cfg})
				}
			}
		}
		if req.PrefixEnd != "" {
			cfg := maps.Clone(base)
			cfg["time_end"] = req.PrefixEnd
			proposed = append(proposed, Trial{"prefix", "prefix", cfg})
		}
	}
	return normalizedTrials(proposed)
}

type BacktestInput struct {
	Configs map[string]string
	Paths   []string
}

type BacktestTask struct {
	ID       int64  `json:"id"`
	Status   int    `json:"status"`
	Terminal bool   `json:"terminal"`
	Stage    string `json:"stage"`
	Path     string `json:"path"`
	Pairs    string `json:"pairs"`
	Periods  string `json:"periods"`
	Start    int64  `json:"startAt"`
	End      int64  `json:"stopAt"`
}

type BacktestBackend interface {
	Preflight(context.Context, BacktestInput, bool) (json.RawMessage, error)
	Submit(context.Context, BacktestInput, string) (int64, error)
	Task(context.Context, int64) (BacktestTask, error)
	Summary(context.Context, int64) (json.RawMessage, error)
}

type TrialRecord struct {
	Trial
	Protocol  TrialProtocol   `json:"protocol"`
	BinarySHA string          `json:"binary_sha256"`
	MarketSHA string          `json:"market_sha256"`
	BaseSHA   string          `json:"base_sha256"`
	FrozenSHA string          `json:"frozen_sha256,omitempty"`
	Key       string          `json:"idempotency_key"`
	TaskID    int64           `json:"task_id"`
	Preflight json.RawMessage `json:"preflight"`
	Task      BacktestTask    `json:"task"`
	Summary   json.RawMessage `json:"summary,omitempty"`
}

const taskDone = 3

func (r *Run) records(dir string) (map[string]TrialRecord, error) {
	result := make(map[string]TrialRecord)
	d, err := r.root.Open(dir)
	if errors.Is(err, os.ErrNotExist) {
		return result, nil
	}
	if err != nil {
		return nil, err
	}
	defer d.Close()
	names, err := d.Readdirnames(-1)
	if err != nil {
		return nil, err
	}
	for _, name := range names {
		id, ok := strings.CutSuffix(name, ".json")
		if !ok {
			continue
		}
		if !identifier.MatchString(id) {
			return nil, fmt.Errorf("invalid trial filename %q", name)
		}
		var record TrialRecord
		if err := r.readJSON(dir+"/"+name, &record); err != nil {
			return nil, err
		}
		if record.ID != id {
			return nil, fmt.Errorf("trial filename %q differs from trial ID", name)
		}
		result[id] = record
	}
	return result, nil
}

// The matrix commits a replacement after its archival record is durable.
// A process interrupted during publication may leave two copies of the failed record.
func (r *Run) matrixRecords(rows []Trial) (active, archived map[string]TrialRecord, err error) {
	active, err = r.records("trials")
	if err != nil {
		return nil, nil, err
	}
	archived, err = r.records("trial_history")
	if err != nil {
		return nil, nil, err
	}
	planned := make(map[string]bool, len(rows))
	for _, row := range rows {
		planned[row.ID] = true
	}
	for id, old := range archived {
		if old.TaskID <= 0 || old.Task.ID != old.TaskID || !old.Task.Terminal || old.Task.Status == taskDone || len(old.Summary) != 0 {
			return nil, nil, fmt.Errorf("%s: archive must contain a terminal failed task", id)
		}
		if rec, ok := active[id]; ok && !reflect.DeepEqual(rec, old) {
			return nil, nil, fmt.Errorf("%s: active and archived records disagree", id)
		}
		if planned[id] {
			if _, ok := active[id]; !ok {
				return nil, nil, fmt.Errorf("%s: archived trial ID cannot be reused", id)
			}
			delete(archived, id)
		} else {
			delete(active, id)
		}
	}
	return active, archived, nil
}

type Progress struct {
	TrialID   string `json:"trial_id,omitempty"`
	TaskID    int64  `json:"task_id,omitempty"`
	Status    string `json:"status"`
	Completed int    `json:"completed"`
	Total     int    `json:"total"`
}

func (r *Run) Advance(ctx context.Context, backend BacktestBackend, revalidation bool) (Progress, error) {
	ctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	var progress Progress
	err := r.mutate(ctx, func() error {
		var err error
		progress, err = r.advance(ctx, backend, revalidation)
		return err
	})
	if errors.Is(err, context.DeadlineExceeded) {
		progress.Status = "timeout"
		return progress, nil
	}
	return progress, err
}

// advanceInputs is the validated state a single advance step works from.
type advanceInputs struct {
	state     ProtocolState
	stage     StageState
	exp       Experiment
	rows      []Trial
	base      []byte
	binary    string
	market    string
	dir       string
	frozenSHA string
	records   map[string]TrialRecord
	archived  map[string]TrialRecord
}

// newRecord builds the expected record for a row from the pinned inputs.
func (in *advanceInputs) newRecord(row Trial) TrialRecord {
	return newTrialRecord(row, in.exp.snapshot(row.Phase), in.binary, in.market, digestBytes(in.base), in.frozenSHA)
}

// loadAdvanceInputs reads the protocol, stages, matrix, pinned digests and existing trial records.
func (r *Run) loadAdvanceInputs(revalidation bool) (*advanceInputs, error) {
	in := &advanceInputs{}
	var err error
	if in.state, err = r.Protocol(); err != nil {
		return nil, err
	}
	if in.stage, err = r.Stages(); err != nil {
		return nil, err
	}
	if in.exp, in.rows, err = r.matrix(); err != nil {
		return nil, err
	}
	if in.base, err = r.root.ReadFile("workspace/data/config.yml"); err != nil {
		return nil, err
	}
	if in.binary, err = r.digest("workspace/" + BinaryName()); err != nil {
		return nil, err
	}
	in.market, err = r.digest("workspace/data/markets.json")
	if err != nil || in.market != r.Manifest.MarketSHA {
		return nil, fmt.Errorf("workspace market snapshot differs from manifest")
	}
	in.dir = "trials"
	if revalidation {
		in.dir = "revalidation/trials"
		in.rows, in.frozenSHA, err = r.revalidationRows(in.exp, in.binary, in.market, digestBytes(in.base))
		if err != nil {
			return nil, err
		}
		in.records, err = r.records(in.dir)
	} else {
		in.records, in.archived, err = r.matrixRecords(in.rows)
	}
	if err != nil {
		return nil, err
	}
	return in, nil
}

// checkRecordsMatchRows verifies row IDs are unique, recorded inputs are unchanged and no record is orphaned.
func (in *advanceInputs) checkRecordsMatchRows() error {
	keys := make(map[string]bool)
	for _, row := range in.rows {
		if !identifier.MatchString(row.ID) || keys[row.ID] {
			return fmt.Errorf("invalid or duplicate trial ID %q", row.ID)
		}
		keys[row.ID] = true
		if rec, ok := in.records[row.ID]; ok {
			if !sameTrialInputs(rec, in.newRecord(row)) {
				return fmt.Errorf("%s: frozen trial inputs changed", row.ID)
			}
		}
	}
	for id := range in.records {
		if !keys[id] {
			return fmt.Errorf("plan omits submitted trial %s", id)
		}
	}
	return nil
}

// checkTrialBudget rejects a matrix that exceeds the protocol trial budget.
func (in *advanceInputs) checkTrialBudget() error {
	trialMax := in.state.Protocol.TrialMax
	if len(in.rows)+len(in.archived) <= trialMax {
		return nil
	}
	for _, row := range slices.Backward(in.rows) {
		if _, exists := in.records[row.ID]; !exists {
			return fmt.Errorf("matrix exceeds current trial budget %d: use research_plan or banbot research plan with withdraw to remove planned rows such as %q, or raise the budget", trialMax, row.ID)
		}
	}
	return fmt.Errorf("matrix exceeds current trial budget %d with existing trial records", trialMax)
}

func (r *Run) advance(ctx context.Context, backend BacktestBackend, revalidation bool) (Progress, error) {
	var progress Progress
	in, err := r.loadAdvanceInputs(revalidation)
	if err != nil {
		return progress, err
	}
	progress.Total = len(in.rows)
	if err := in.checkRecordsMatchRows(); err != nil {
		return progress, err
	}
	if !revalidation {
		if err := in.checkTrialBudget(); err != nil {
			return progress, err
		}
	}
	for i, row := range in.rows {
		record, exists := in.records[row.ID]
		if exists && len(record.Summary) != 0 {
			progress.Completed++
			continue
		}
		progress.TrialID, progress.TaskID = row.ID, record.TaskID
		err := r.advanceRow(ctx, backend, revalidation, in, i, record, exists, &progress)
		return progress, err
	}
	progress.Status = "done"
	return progress, nil
}

// advanceRow progresses the first unfinished trial: preflight and submit it, or poll and collect its task.
func (r *Run) advanceRow(ctx context.Context, backend BacktestBackend, revalidation bool, in *advanceInputs, i int, record TrialRecord, exists bool, progress *Progress) error {
	row := in.rows[i]
	if !revalidation && record.TaskID == 0 {
		if err := validateTrial(in.state.Protocol, in.exp, row, in.rows[:i]); err != nil {
			if exists {
				return fmt.Errorf("%s conflicts with the current protocol and has a preflight record: restore a compatible protocol to resume submission: %w", row.ID, err)
			}
			return fmt.Errorf("%s conflicts with the current protocol: use research_plan or banbot research plan with withdraw: %w", row.ID, err)
		}
	}
	required := "optimize"
	if row.Phase == "probe" {
		required = "backtest"
	}
	if in.state.Protocol.stageEnabled(required) && in.stage.Stages[required].Status != "running" {
		return fmt.Errorf("start stage %s first", required)
	}
	if !exists || record.TaskID == 0 {
		return r.submitTrial(ctx, backend, revalidation, in, row, progress)
	}
	return r.pollTrial(ctx, backend, in.dir, row, record, progress)
}

// submitTrial writes the preflight record then submits the trial to the backend.
func (r *Run) submitTrial(ctx context.Context, backend BacktestBackend, revalidation bool, in *advanceInputs, row Trial, progress *Progress) error {
	if err := r.root.MkdirAll(in.dir, 0700); err != nil {
		return err
	}
	record := in.newRecord(row)
	raw, err := json.Marshal(row.Config)
	if err != nil {
		return err
	}
	input := BacktestInput{map[string]string{"base.yml": string(in.base), "trial.yml": string(raw)}, []string{"base.yml", "trial.yml"}}
	record.Preflight, err = backend.Preflight(ctx, input, revalidation)
	if err != nil {
		return err
	}
	if err := r.saveJSON(in.dir+"/"+row.ID+".json", record); err != nil {
		return err
	}
	record.TaskID, err = backend.Submit(ctx, input, record.Key)
	if err != nil {
		return err
	}
	progress.TaskID, progress.Status = record.TaskID, "submitted"
	return r.saveJSON(in.dir+"/"+row.ID+".json", record)
}

// pollTrial refreshes a submitted trial's task and stores its summary once done.
func (r *Run) pollTrial(ctx context.Context, backend BacktestBackend, dir string, row Trial, record TrialRecord, progress *Progress) error {
	var err error
	record.Task, err = backend.Task(ctx, record.TaskID)
	if err != nil {
		return err
	}
	if record.Task.ID != record.TaskID {
		return fmt.Errorf("%s: unexpected task identity", row.ID)
	}
	progress.Status = "running"
	if record.Task.Terminal {
		progress.Status = "failed"
		if record.Task.Status == taskDone {
			record.Summary, err = backend.Summary(ctx, record.TaskID)
			if err != nil {
				return err
			}
			progress.Completed++
			progress.Status = "completed"
		}
	}
	return r.saveJSON(dir+"/"+row.ID+".json", record)
}

func newTrialRecord(row Trial, p TrialProtocol, binary, market, base, frozen string) TrialRecord {
	record := TrialRecord{Trial: row, Protocol: p, BinarySHA: binary, MarketSHA: market, BaseSHA: base, FrozenSHA: frozen}
	raw, _ := json.Marshal(record)
	record.Key = digestBytes(raw)
	return record
}

func sameTrialInputs(got, expected TrialRecord) bool {
	return got.Key == expected.Key && got.BinarySHA == expected.BinarySHA && got.MarketSHA == expected.MarketSHA &&
		got.BaseSHA == expected.BaseSHA && got.FrozenSHA == expected.FrozenSHA && reflect.DeepEqual(got.Trial, expected.Trial) &&
		reflect.DeepEqual(got.Protocol, expected.Protocol)
}
