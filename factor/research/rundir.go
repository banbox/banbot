package research

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"path"
	"regexp"
	"slices"
)

// RunDirSchemaVersion is the schema_version of RunManifest, the index of a factor run directory (`research --out`,
// `backtest --out` of a factor policy). Adding a field or an artifact role does not bump it; renaming, removing or
// re-defining one does. A reader refuses a manifest whose version it does not know.
const RunDirSchemaVersion = 1

// RunDirKind is RunManifest.Kind of a factor run directory.
const RunDirKind = "factor_run"

// RunManifestFile is the manifest's file name at the root of the run directory.
const RunManifestFile = "run-manifest.json"

// Artifact roles of a factor run directory. Every role names one file, except RoleStrategy (one per factor
// strategy) and RoleAccount (one directory per account, events mode only).
const (
	RoleConfig   = "config"          // config.yml: the effective configuration
	RoleResolved = "resolved_config" // resolved.json: final defaults and their sources
	RoleEvents   = "events"          // events.jsonl: the JSON-lines event stream (panel, decision, evaluation, nav, run-completed)
	RoleResult   = "result"          // run.json: the aggregate result {Version, Status, Errors, Results[]}
	RoleStrategy = "strategy"        // strategy-N.json: the run artifact of the N-th factor strategy
	RoleAccount  = "account"         // account-<name>/: versioned event/posting blocks of one paper account
)

// RunArtifact is one file or directory of a run directory; Path is relative to the run directory, slash separated.
type RunArtifact struct {
	Role string `json:"role"`
	Path string `json:"path"`
}

// RunManifest is run-manifest.json: the stable index a consumer (`tool factor-analysis`) reads instead of guessing
// file names. It is written last, after every artifact is complete, and lists only artifacts that exist.
type RunManifest struct {
	SchemaVersion int `json:"schema_version"`
	// Kind is always RunDirKind.
	Kind string `json:"kind"`
	// Command is the command that produced the directory: "research" or "backtest".
	Command string `json:"command"`
	// Status is the run status of run.json: "complete" or "incomplete" (an error, an unresolved label or an error
	// issue); "incomplete" directories still hold the artifacts that were written.
	Status string `json:"status"`
	// Strategies is the number of factor strategies of the run.
	Strategies int           `json:"strategies"`
	Artifacts  []RunArtifact `json:"artifacts"`
}

var strategyArtifactName = regexp.MustCompile(`^strategy-[0-9]+\.json$`)

// ClassifyRunArtifact names the role of a root entry of a run directory ("" = not an artifact of the layout).
func ClassifyRunArtifact(name string, dir bool) string {
	switch {
	case dir && len(name) > len("account-") && name[:len("account-")] == "account-":
		return RoleAccount
	case dir:
		return ""
	case name == "config.yml":
		return RoleConfig
	case name == "resolved.json":
		return RoleResolved
	case name == "events.jsonl":
		return RoleEvents
	case name == "run.json":
		return RoleResult
	case strategyArtifactName.MatchString(name):
		return RoleStrategy
	}
	return ""
}

// BuildRunManifest indexes the artifacts present in the root of source, in role then name order.
func BuildRunManifest(source fs.FS, command, status string, strategies int) (RunManifest, error) {
	entries, err := fs.ReadDir(source, ".")
	if err != nil {
		return RunManifest{}, err
	}
	manifest := RunManifest{SchemaVersion: RunDirSchemaVersion, Kind: RunDirKind, Command: command, Status: status, Strategies: strategies, Artifacts: []RunArtifact{}}
	for _, entry := range entries {
		if role := ClassifyRunArtifact(entry.Name(), entry.IsDir()); role != "" {
			manifest.Artifacts = append(manifest.Artifacts, RunArtifact{Role: role, Path: entry.Name()})
		}
	}
	order := []string{RoleConfig, RoleResolved, RoleEvents, RoleResult, RoleStrategy, RoleAccount}
	slices.SortStableFunc(manifest.Artifacts, func(a, b RunArtifact) int {
		if d := slices.Index(order, a.Role) - slices.Index(order, b.Role); d != 0 {
			return d
		}
		switch {
		case a.Path < b.Path:
			return -1
		case a.Path > b.Path:
			return 1
		}
		return 0
	})
	return manifest, nil
}

// Find returns the path of the first artifact with the role ("" when absent).
func (m RunManifest) Find(role string) string {
	for _, a := range m.Artifacts {
		if a.Role == role {
			return a.Path
		}
	}
	return ""
}

// ErrNoRunManifest reports a directory without run-manifest.json (a run written before the manifest existed, or not
// a run directory).
var ErrNoRunManifest = errors.New("no " + RunManifestFile)

// ErrBadRunManifest wraps every reason a present run-manifest.json is refused (unreadable JSON, unknown
// schema_version, another kind, an unsafe path).
var ErrBadRunManifest = errors.New("invalid " + RunManifestFile)

// ReadRunManifest reads and validates run-manifest.json at the root of source. A missing file is ErrNoRunManifest;
// an unknown schema_version, another kind or a path leaving the directory is an error.
func ReadRunManifest(source fs.FS) (RunManifest, error) {
	raw, err := fs.ReadFile(source, RunManifestFile)
	if errors.Is(err, fs.ErrNotExist) {
		return RunManifest{}, ErrNoRunManifest
	}
	if err != nil {
		return RunManifest{}, err
	}
	var manifest RunManifest
	if err := json.Unmarshal(raw, &manifest); err != nil {
		return RunManifest{}, fmt.Errorf("%w: %v", ErrBadRunManifest, err)
	}
	if manifest.SchemaVersion != RunDirSchemaVersion {
		return RunManifest{}, fmt.Errorf("%w: unsupported schema_version %d (this build reads %d)", ErrBadRunManifest, manifest.SchemaVersion, RunDirSchemaVersion)
	}
	if manifest.Kind != RunDirKind {
		return RunManifest{}, fmt.Errorf("%w: kind %q is not %q", ErrBadRunManifest, manifest.Kind, RunDirKind)
	}
	for _, a := range manifest.Artifacts {
		if !fs.ValidPath(a.Path) || a.Path == "." || path.Clean(a.Path) != a.Path {
			return RunManifest{}, fmt.Errorf("%w: artifact path %q is not a relative path inside the directory", ErrBadRunManifest, a.Path)
		}
	}
	return manifest, nil
}

// OpenRunEvents opens the events stream of a factor run directory: the manifest's events artifact when the
// directory has a manifest, else events.jsonl (or run/events.jsonl) of a directory written before it.
func OpenRunEvents(source fs.FS) (fs.File, error) {
	manifest, err := ReadRunManifest(source)
	switch {
	case err == nil:
		name := manifest.Find(RoleEvents)
		if name == "" {
			return nil, fmt.Errorf("%s lists no events artifact: %w", RunManifestFile, fs.ErrNotExist)
		}
		return source.Open(name)
	case !errors.Is(err, ErrNoRunManifest):
		return nil, err
	}
	var file fs.File
	for _, name := range []string{"events.jsonl", "run/events.jsonl"} {
		if file, err = source.Open(name); !errors.Is(err, fs.ErrNotExist) {
			break
		}
	}
	return file, err
}
