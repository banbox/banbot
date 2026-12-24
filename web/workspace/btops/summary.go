package btops

import (
	"encoding/json"
	"slices"

	"github.com/banbox/banbot/web/workspace/devapi"
)

type summaryIn struct {
	devapi.McpTaskArgs
	Include []string `json:"include,omitempty" validate:"max=4,dive,oneof=equity groups symbols all" jsonschema:"Large sections to add: equity, groups, symbols or all"`
}

// summarySectionBytes is the size above which a value of a report is left out of the default summary.
const summarySectionBytes = 4096

// summarySections are the sections of a report that include names; any other value above summarySectionBytes
// comes with "all" only.
var summarySections = map[string]string{
	"plots": "equity", "strategyEquity": "equity", "dailyEquity": "equity", "dailyReturns": "equity",
	"drawDowns": "equity", "entLabels": "equity", "entDatasets": "equity",
	"pairGrps": "groups", "dateGrps": "groups", "enterGrps": "groups", "exitGrps": "groups", "profitGrps": "groups",
	"marketGrps": "groups", "assetGrps": "groups", "settleGrps": "groups", "policyGrps": "groups", "feeBreakdown": "groups",
}

// compactSummary leaves the large sections out of a report detail unless include asks for them, and names each one
// with its size under "omitted". Warnings and the run card are always kept; the server's directory never is.
func compactSummary(out map[string]any, include []string) error {
	all := slices.Contains(include, "all")
	omitted := map[string]int{}
	if symbols, ok := out["exsMap"]; ok && !all && !slices.Contains(include, "symbols") {
		raw, err := json.Marshal(symbols)
		if err != nil {
			return err
		}
		omitted["exsMap"] = len(raw)
		delete(out, "exsMap")
	}
	var prune func(value any) (map[string]json.RawMessage, error)
	prune = func(value any) (map[string]json.RawMessage, error) {
		raw, err := json.Marshal(value)
		if err != nil {
			return nil, err
		}
		var fields map[string]json.RawMessage
		if err := json.Unmarshal(raw, &fields); err != nil {
			return nil, err
		}
		delete(fields, "outDir")
		for name, child := range fields {
			section, named := summarySections[name]
			large := len(child) > summarySectionBytes && (child[0] == '{' || child[0] == '[')
			switch {
			case all || name == "distortionWarnings" || named && slices.Contains(include, section):
			case name == "Results" && len(child) > 0 && child[0] == '[': // the unified report: prune each result
				var rows []any
				if err := json.Unmarshal(child, &rows); err != nil {
					return nil, err
				}
				kept := make([]map[string]json.RawMessage, len(rows))
				for i, row := range rows {
					if kept[i], err = prune(row); err != nil {
						return nil, err
					}
				}
				if fields[name], err = json.Marshal(kept); err != nil {
					return nil, err
				}
			case named || large:
				omitted[name] = len(child)
				delete(fields, name)
			}
		}
		return fields, nil
	}
	for _, key := range []string{"detail", "unified"} {
		value, ok := out[key]
		if !ok || value == nil {
			continue
		}
		fields, err := prune(value)
		if err != nil {
			return err
		}
		out[key] = fields
	}
	if len(omitted) > 0 {
		out["omitted_bytes"] = omitted
	}
	return nil
}
