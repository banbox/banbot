package research

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
)

type RevalidationPlan struct {
	Primary string               `json:"primary_trial"`
	Windows []RevalidationWindow `json:"windows"`
}

type RevalidationWindow struct {
	ID    string   `json:"id"`
	Pairs []string `json:"pairs"`
	Start string   `json:"time_start"`
	End   string   `json:"time_end"`
}

func (r *Run) SetRevalidation(ctx context.Context, plan RevalidationPlan) error {
	return r.mutate(ctx, func() error {
		raw, err := json.MarshalIndent(plan, "", "  ")
		if err != nil {
			return err
		}
		if _, _, err := r.validateRevalidation(plan); err != nil {
			return err
		}
		existing, err := r.records("revalidation/trials")
		if err != nil {
			return err
		}
		if len(existing) > 0 {
			var current RevalidationPlan
			if err := r.readJSON("revalidation/plan.json", &current); err != nil {
				return err
			}
			previous, _ := json.MarshalIndent(current, "", "  ")
			if string(previous) != string(raw) {
				return fmt.Errorf("revalidation plan already has submitted trials")
			}
			return nil
		}
		if err := r.root.MkdirAll("revalidation", 0700); err != nil {
			return err
		}
		return r.saveJSON("revalidation/plan.json", plan)
	})
}

func (r *Run) revalidationRows(e Experiment, binary, market, base string) ([]Trial, string, error) {
	var plan RevalidationPlan
	if err := r.readJSON("revalidation/plan.json", &plan); err != nil {
		return nil, "", err
	}
	raw, _ := json.MarshalIndent(plan, "", "  ")
	rows, primary, err := r.validateRevalidation(plan)
	if err != nil {
		return nil, "", err
	}
	if primary.BinarySHA != binary || primary.MarketSHA != market || primary.BaseSHA != base ||
		primary.Protocol.FrozenTrial != e.FrozenTrial {
		return nil, "", fmt.Errorf("workspace differs from frozen holdout")
	}
	source, err := r.digest("trials/" + plan.Primary + ".json")
	return rows, digestBytes(append(raw, []byte(source)...)), err
}

func (r *Run) validateRevalidation(plan RevalidationPlan) ([]Trial, TrialRecord, error) {
	e, rows, err := r.matrix()
	if err != nil {
		return nil, TrialRecord{}, err
	}
	records, err := r.records("trials")
	if err != nil {
		return nil, TrialRecord{}, err
	}
	p := records[plan.Primary]
	f := records[e.FrozenTrial]
	if p.Phase != "holdout" || p.Task.Status != taskDone || f.Task.Status != taskDone || len(p.Summary) == 0 ||
		p.Protocol.FrozenTrial != f.ID || p.TaskID <= f.TaskID ||
		p.BinarySHA != f.BinarySHA || p.MarketSHA != f.MarketSHA || p.BaseSHA != f.BaseSHA {
		return nil, p, fmt.Errorf("revalidation requires the completed frozen holdout and training trial")
	}
	protocol, err := r.Protocol()
	if err != nil {
		return nil, p, err
	}
	found := false
	for i, row := range rows {
		if row.ID == p.ID {
			found = true
			if err := protocol.validateRecordedTrial(e, p.Trial, rows[:i]); err != nil {
				return nil, p, err
			}
			break
		}
	}
	if !found {
		return nil, p, fmt.Errorf("primary holdout is missing from the matrix")
	}
	var market struct {
		Markets map[string]json.RawMessage `json:"markets"`
	}
	if err := r.readJSON("workspace/data/markets.json", &market); err != nil {
		return nil, p, err
	}
	type usedWindow struct {
		span
		pairs []string
	}
	used := []usedWindow{}
	for _, rec := range []TrialRecord{f, p} {
		w, err := rec.window()
		pairs := stringsIn(rec.Config["pairs"])
		if err != nil || len(pairs) == 0 {
			return nil, p, fmt.Errorf("training and holdout need explicit windows and pairs")
		}
		used = append(used, usedWindow{w, pairs})
	}
	seen := make(map[string]bool)
	var result []Trial
	for _, item := range plan.Windows {
		if !identifier.MatchString(item.ID) || seen[item.ID] || len(item.Pairs) == 0 {
			return nil, p, fmt.Errorf("invalid or repeated revalidation ID or empty pairs")
		}
		seen[item.ID] = true
		w, err := window(item.Start, item.End)
		if err != nil {
			return nil, p, err
		}
		pairs := make(map[string]bool)
		for _, pair := range item.Pairs {
			if market.Markets[pair] == nil || pairs[pair] {
				return nil, p, fmt.Errorf("%s: pairs must be distinct and in the frozen market snapshot", item.ID)
			}
			pairs[pair] = true
			for _, prior := range used {
				if slices.Contains(prior.pairs, pair) && w.start < prior.end && prior.start < w.end {
					return nil, p, fmt.Errorf("%s: revalidation overlaps prior window for %s", item.ID, pair)
				}
			}
		}
		used = append(used, usedWindow{w, item.Pairs})
		config := maps.Clone(p.Config)
		config["pairs"], config["time_start"], config["time_end"] = item.Pairs, item.Start, item.End
		result = append(result, Trial{item.ID, "holdout", config})
	}
	result, err = normalizedTrials(result)
	return result, p, err
}

func stringsIn(value any) []string {
	rows, _ := value.([]any)
	result := make([]string, 0, len(rows))
	for _, row := range rows {
		s, ok := row.(string)
		if !ok || s == "" {
			return nil
		}
		result = append(result, s)
	}
	return result
}
