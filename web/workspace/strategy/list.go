package strategy

import (
	"github.com/banbox/banbot/web/workspace/editor"
	wresearch "github.com/banbox/banbot/web/workspace/research"
)

// ListOut is the strategy catalog with the time-series names and Go sources of the project.
type ListOut struct {
	wresearch.StrategyCatalog
	TimeSeries []string          `json:"time_series"`
	Sources    []editor.FileNode `json:"sources"`
}

// List joins the catalog of this build with the strategy names the binary offers and the project's Go sources.
func List(tree []editor.FileNode, names []string) ListOut {
	if len(names) == 1 && names[0] == "" {
		names = []string{}
	}
	return ListOut{wresearch.Catalog(), names, editor.GoSources(tree)}
}
