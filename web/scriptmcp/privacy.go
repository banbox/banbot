package scriptmcp

import (
	"encoding/json"
	"slices"
)

// modelKeys lists, per tool, the top-level result fields that may be shown to
// an external model when trading-data sharing is off. Script outputs, logs,
// notices and intents may embed market or account data and stay in the browser.
var modelKeys = map[string][]string{
	"script_run": {"ok", "dry_run", "name", "version", "slot", "hash", "meta", "granted", "sandbox_budget_ms", "duration_ms",
		"output_shape", "summary", "next_step", "stage", "error", "suggestion", "retry", "limit", "mode", "task_id", "hint", "logs_truncated"},
}

// perRunKeys are the fields of each get_script_runs record visible to the model.
var perRunKeys = []string{"id", "time_ms", "name", "version", "hash", "slot", "origin", "ok", "error_kind", "error", "duration_ms"}

// ModelView returns the JSON a model may see for a script tool result. Tools
// other than script_run and get_script_runs carry no trading data (sources,
// versions, contracts) and pass through unchanged. data must be the handler's
// result value.
func ModelView(tool string, data any, full json.RawMessage) string {
	switch tool {
	case "script_run":
		return filterTop(data, modelKeys[tool])
	case "get_script_runs":
		raw, _ := json.Marshal(data)
		var recs []map[string]any
		if json.Unmarshal(raw, &recs) != nil {
			return `{"status":"visible_in_browser_only"}`
		}
		for _, r := range recs {
			for k := range r {
				if !slices.Contains(perRunKeys, k) {
					delete(r, k)
				}
			}
		}
		out, _ := json.Marshal(map[string]any{"runs": recs, "details": "outputs and logs visible_in_browser_only"})
		return string(out)
	}
	return string(full)
}

func filterTop(data any, keys []string) string {
	m := toMap(data)
	for k := range m {
		if !slices.Contains(keys, k) {
			delete(m, k)
		}
	}
	m["output"] = "visible_in_browser_only"
	out, _ := json.Marshal(m)
	return string(out)
}
