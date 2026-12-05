package inspect

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"time"
)

const maxAlertStateBytes = 4 << 10

func alertStatePath(node Node) string {
	key := sha256.Sum256([]byte(node.ID + "\x00" + node.Account))
	return filepath.Join(node.ResultsDir, fmt.Sprintf(".inspect-alerts-v1-%x.json", key))
}

func (r *Runner) notify(node Node, report Report) error {
	path := alertStatePath(node)
	sent, err := readAlertState(path)
	if err != nil {
		return fmt.Errorf("read %q: %w", path, err)
	}
	active := make(map[string]bool, len(report.Findings)+len(report.Unavailable))
	for _, findings := range [][]Finding{report.Findings, report.Unavailable} {
		for _, finding := range findings {
			active[finding.Code] = true
		}
	}
	changed := false
	now := report.SnapshotAt
	for code, at := range sent {
		_, known := findingPaths[code]
		if !known || !active[code] || now.Sub(at) >= r.config.RepeatAfter {
			delete(sent, code)
			changed = true
		}
	}

	var eligible []Finding
	if !now.Before(node.SilenceUntil) {
		for _, finding := range report.Findings {
			if _, exists := sent[finding.Code]; exists || !finding.KnownCode() {
				continue
			}
			sent[finding.Code] = now
			eligible = append(eligible, finding)
			changed = true
		}
	}
	if !changed {
		return nil
	}
	// Reserve this batch before handing it to the asynchronous RPC session.
	if err := writeAlertState(path, sent); err != nil {
		return fmt.Errorf("persist %q: %w", path, err)
	}
	link := node.Origin + "/dash/inspect?" + url.Values{"account": {node.Account}}.Encode()
	for _, finding := range eligible {
		r.options.Notify(Alert{Node: node.ID, Account: node.Account, SnapshotAt: now, Finding: finding, Link: link})
	}
	return nil
}

func readAlertState(path string) (map[string]time.Time, error) {
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return make(map[string]time.Time), nil
	}
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || info.Size() > maxAlertStateBytes {
		return nil, errors.New("alert state must be a regular file of at most 4 KiB")
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	data, err := io.ReadAll(io.LimitReader(file, maxAlertStateBytes+1))
	if err != nil {
		return nil, err
	}
	var sent map[string]time.Time
	if len(data) > maxAlertStateBytes || json.Unmarshal(data, &sent) != nil || sent == nil {
		return nil, errors.New("invalid alert state")
	}
	for _, at := range sent {
		if at.IsZero() {
			return nil, errors.New("invalid alert timestamp")
		}
	}
	return sent, nil
}

func writeAlertState(path string, sent map[string]time.Time) error {
	file, err := os.CreateTemp(filepath.Dir(path), ".inspect-alerts-*.tmp")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	err = json.NewEncoder(file).Encode(sent)
	if err == nil {
		err = file.Sync()
	}
	if err := errors.Join(err, file.Close()); err != nil {
		return err
	}
	return publishAlertState(file.Name(), path)
}
