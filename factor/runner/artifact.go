package runner

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"github.com/banbox/banbot/internal/fsroot"
	"os"
	"path/filepath"

	"github.com/banbox/banbot/factor/backtest"
	fportfolio "github.com/banbox/banbot/factor/portfolio"
	"github.com/banbox/banbot/factor/research"
)

// TargetAcceptedOutput reports successful admission, without claiming a fill.
// Executed remains the legacy callback alias for consumers implementing Output.
type TargetAcceptedOutput interface {
	TargetAccepted(*fportfolio.TargetPortfolio, backtest.State, int64) error
}

func emitTargetAccepted(out Output, p *fportfolio.TargetPortfolio, state backtest.State, at int64) error {
	if accepted, ok := out.(TargetAcceptedOutput); ok {
		return accepted.TargetAccepted(p, state, at)
	}
	return out.Executed(p, state, at)
}

type RunArtifact struct {
	Version int      `json:"version"`
	Status  string   `json:"status"`
	Errors  []string `json:"errors,omitempty"`
	Result  Result   `json:"result"`
}
type RunArtifactOutput interface{ RunFinished(RunArtifact) error }

func makeRunArtifact(result Result, err error) RunArtifact {
	artifact := RunArtifact{Version: 1, Status: "complete", Result: result}
	if err != nil {
		artifact.Status = "incomplete"
		artifact.Errors = []string{err.Error()}
	} else if result.Unresolved > 0 || research.HasError(result.Issues) {
		artifact.Status = "incomplete"
	}
	return artifact
}
func (o *JSONOutput) RunFinished(artifact RunArtifact) error {
	return json.NewEncoder(o.Writer).Encode(struct {
		Kind string
		RunArtifact
	}{"run-completed", artifact})
}

// WriteRunArtifact publishes only a fully written/synced versioned JSON file. Every file operation runs through
// files (see Config.Files), which holds the data directory open: a nil root, `..`, an absolute path outside it or a
// symbolic link leading out of it is rejected, also when the link appears after the path was first checked.
func WriteRunArtifact(grant fsroot.Grant, path string, artifact RunArtifact) (err error) {
	files := fsroot.RootOf(grant)
	if files == nil {
		return errors.New("runner: writing a run artifact needs the data directory root of the host")
	}
	if path, err = files.Resolve(path); err != nil {
		return err
	}
	if err = files.MkdirAll(filepath.Dir(path), 0755); err != nil {
		return err
	}
	var suffix [8]byte
	if _, err = rand.Read(suffix[:]); err != nil {
		return err
	}
	tmp := filepath.Join(filepath.Dir(path), ".run-"+hex.EncodeToString(suffix[:])+".json")
	file, err := files.OpenFile(tmp, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	defer func() { _ = file.Close(); _ = files.Remove(tmp) }()
	if err = json.NewEncoder(file).Encode(artifact); err != nil {
		return err
	}
	if err = file.Sync(); err != nil {
		return err
	}
	if err = file.Close(); err != nil {
		return err
	}
	return files.Rename(tmp, path)
}
