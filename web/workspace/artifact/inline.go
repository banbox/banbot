package artifact

import (
	"path/filepath"
	"strings"

	"github.com/banbox/banbot/config"

	"github.com/banbox/banbot/web/workspace/report"
)

// Per-run and per-batch bounds of inline configuration.
const (
	ConfigLimit   = 256 << 10
	maxRunFiles   = 16
	maxNameBytes  = 256
	maxBatchBytes = 1 << 20
	JSONLimit     = 16 << 20
	EventLimit    = 256 << 20
)

// HasParentComponent reports whether path contains a ".." element in either separator style.
func HasParentComponent(path string) bool {
	for _, part := range strings.FieldsFunc(path, func(r rune) bool { return r == '/' || r == '\\' }) {
		if part == ".." {
			return true
		}
	}
	return false
}

// DefaultPaths lists the inline configuration names in merge order: config.yml first, config.local.yml last.
func DefaultPaths(configs map[string]string) []string {
	paths := make([]string, 0, len(configs))
	for path := range configs {
		paths = append(paths, path)
	}
	return config.OrderLayers(paths)
}

// ValidateConfigs checks that inline YAML is keyed by project-relative names and every path names a
// nonempty entry.
func ValidateConfigs(configs map[string]string, paths []string) error {
	invalid := func(field, reason string) error {
		return &Error{Kind: Invalid, Stage: "validation", Field: field, Reason: reason}
	}
	if len(configs) == 0 {
		return invalid("configs", "provide inline YAML keyed by a project-relative filename")
	}
	for path, contents := range configs {
		ext := filepath.Ext(path)
		if filepath.IsAbs(path) || HasParentComponent(path) || (ext != ".yml" && ext != ".yaml") {
			return invalid("configs", "use relative YAML filenames within the project")
		}
		if strings.TrimSpace(contents) == "" {
			return invalid("configs", "inline configuration contents cannot be empty")
		}
	}
	for _, path := range paths {
		if strings.TrimSpace(configs[path]) == "" {
			return invalid("paths", "every path must name a nonempty inline configuration")
		}
	}
	return nil
}

// Run is one inline backtest configuration of a batch.
type Run struct {
	Configs  map[string]string `json:"configs" validate:"required,min=1,max=16" jsonschema:"Inline YAML keyed by relative file name, at most 16 files"`
	Paths    []string          `json:"paths,omitempty" validate:"max=16" jsonschema:"Merge order of the configs; defaults to config.yml, other names sorted, config.local.yml"`
	Separate bool              `json:"separate,omitempty" jsonschema:"Report each policy separately"`
}

// ValidateRuns checks the shape and size of a batch and fills the default merge order.
func ValidateRuns(runs []Run) error {
	if len(runs) == 0 || len(runs) > report.GridLimit {
		return fail(Invalid, "runs", "expected between 1 and 64 runs")
	}
	total := 0
	for i := range runs {
		run := &runs[i]
		if len(run.Configs) > maxRunFiles || len(run.Paths) > maxRunFiles {
			return fail(Invalid, "configs", "expected at most 16 files and 16 paths per run")
		}
		for name, contents := range run.Configs {
			total += len(name) + len(contents)
			if len(contents) > ConfigLimit || len(name) > maxNameBytes || total > maxBatchBytes {
				return fail(Invalid, "configs", "configuration exceeds the per-file or batch size limit")
			}
		}
		if err := ValidateConfigs(run.Configs, run.Paths); err != nil {
			return err
		}
		if len(run.Paths) == 0 {
			run.Paths = DefaultPaths(run.Configs)
		}
	}
	return nil
}
