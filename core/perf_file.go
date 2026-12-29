package core

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// PerfFileName is the file of the strategy performance scores. In a data directory it holds the scores written
// before live runs had files of their own (PerfScope), and what backtests read.
const PerfFileName = "strat_perfs.yml"

// PerfScope names whose strategy performance scores a live run reads and writes: scores feed stake sizing, so a
// paper run must not write those of a real one, nor one account or bot those of another.
type PerfScope struct {
	Bot, Env, Account string
}

// Path is the scope's score file: <dataDir>/strat_perfs/<bot>.<env>.<account>.yml. Names too long for a file
// name are cut and end in "~" and a hash of the whole scope.
func (p PerfScope) Path(dataDir string) string {
	name := escapePerfPart(p.Bot) + "." + escapePerfPart(p.Env) + "." + escapePerfPart(p.Account)
	if len(name) > maxPerfName {
		// "~" is escaped in a part, so a cut name never equals a whole one
		sum := sha256.Sum256([]byte(name))
		name = name[:perfNamePrefix] + "~" + hex.EncodeToString(sum[:16])
	}
	return filepath.Join(dataDir, "strat_perfs", name+".yml")
}

const (
	maxPerfName    = 200
	perfNamePrefix = 120
	// perfDeletedValue marks a job removed by SetJobPerf(key, nil), so an older file does not bring it back.
	perfDeletedValue = "deleted"
)

// SetFallbackPerfs records the scores a live run took from the data directory's strat_perfs.yml. While unchanged
// they are not copied into the run's own file, so that file holds only what the run computed itself.
func (s *State) SetFallbackPerfs(jobs map[string]JobPerf) {
	if s == nil {
		return
	}
	s.flagsMu.Lock()
	defer s.flagsMu.Unlock()
	s.perfFallback = jobs
}

// FirstFallbackReport is true the first time it is called, to report the use of fallback scores once per run.
func (s *State) FirstFallbackReport() bool {
	if s == nil {
		return false
	}
	s.flagsMu.Lock()
	defer s.flagsMu.Unlock()
	first := !s.perfFallbackSaw
	s.perfFallbackSaw = true
	return first
}

// escapePerfPart keeps names apart on any file system: an upper case letter becomes "!" and its lower case, other
// bytes outside [a-z0-9_-] become %XX.
func escapePerfPart(name string) string {
	var b strings.Builder
	for i := 0; i < len(name); i++ {
		switch c := name[i]; {
		case c >= 'a' && c <= 'z', c >= '0' && c <= '9', c == '_', c == '-':
			b.WriteByte(c)
		case c >= 'A' && c <= 'Z':
			b.WriteByte('!')
			b.WriteByte(c - 'A' + 'a')
		default:
			fmt.Fprintf(&b, "%%%02x", c)
		}
	}
	return b.String()
}

// DumpPerfs writes all scores to <outDir>/strat_perfs.yml (backtest results).
func (s *State) DumpPerfs(outDir string) {
	if s == nil {
		return
	}
	jobPerfs, stratPerfSta := s.PerformanceSnapshot()
	path := filepath.Join(outDir, PerfFileName)
	if err := writePerfs(path, jobPerfs, stratPerfSta, nil); err != nil {
		log.Error("save strat_perfs fail", zap.String("path", path), zap.Error(err))
		return
	}
	log.Info("dump strat_perfs ok", zap.String("path", path))
}

// DumpScopedPerfs writes the scores of a live run to the file of its scope; no other file is touched. A failure is
// logged once per run: until a write succeeds, a restart loses what the run has learned.
func (s *State) DumpScopedPerfs(dataDir string, scope PerfScope) {
	if s == nil {
		return
	}
	path := scope.Path(dataDir)
	jobPerfs, stratPerfSta := s.PerformanceSnapshot()
	var deleted []string
	s.flagsMu.RLock()
	for key, old := range s.perfFallback {
		if perf := jobPerfs[key]; perf != nil && *perf == old {
			delete(jobPerfs, key)
		}
	}
	for key := range s.perfDeleted {
		if s.jobPerfs[key] == nil {
			deleted = append(deleted, key)
		}
	}
	s.flagsMu.RUnlock()
	err := writePerfs(path, jobPerfs, stratPerfSta, deleted)
	if err == nil {
		log.Info("dump strat_perfs ok", zap.String("path", path))
		return
	}
	s.flagsMu.Lock()
	first := !s.perfWriteFailed
	s.perfWriteFailed = true
	s.flagsMu.Unlock()
	if first {
		log.Error("strategy performance scores are NOT saved, a restart falls back to older ones",
			zap.String("path", path), zap.Error(err))
	}
}

func writePerfs(path string, jobPerfs map[string]*JobPerf, stratPerfSta map[string]*PerfSta, deleted []string) error {
	perfs := make(map[string]map[string]string)
	put := func(key, value string) {
		// KeyStratSidTf: the strategy name may hold "_" itself, sid and timeframe do not.
		cut := strings.LastIndex(key, "_")
		if cut > 0 {
			cut = strings.LastIndex(key[:cut], "_")
		}
		if cut < 0 {
			return
		}
		data, ok := perfs[key[:cut]]
		if !ok {
			data = make(map[string]string)
			perfs[key[:cut]] = data
		}
		data[key[cut+1:]] = value
	}
	for key, pf := range jobPerfs {
		if pf != nil {
			put(key, fmt.Sprintf("%v|%.5f|%.5f", pf.Num, pf.TotProfit, pf.Score))
		}
	}
	for _, key := range deleted {
		put(key, perfDeletedValue)
	}
	res := make(map[string]interface{})
	for name, sta := range stratPerfSta {
		if sta == nil {
			continue
		}
		res[name] = map[string]interface{}{
			"od_num":     sta.OdNum,
			"last_gp_at": sta.LastGpAt,
			"splits":     sta.Splits,
			"delta":      sta.Delta,
			"perf":       perfs[name],
		}
	}
	data, err := MarshalYaml(res)
	if err != nil {
		return err
	}
	return replaceFile(path, data)
}

// replaceFile writes a file through a temporary one, so a reader or a concurrent writer never sees half of it. A
// symlink is written through to its target and stays a link; a dangling one is refused. An existing file keeps its
// mode, a new one gets 0644.
func replaceFile(path string, data []byte) error {
	mode := os.FileMode(0o644)
	info, err := os.Lstat(path)
	switch {
	case err == nil && info.Mode()&os.ModeSymlink != 0:
		if path, err = filepath.EvalSymlinks(path); err != nil {
			return fmt.Errorf("symlink target: %w", err)
		}
		if info, err = os.Stat(path); err != nil {
			return err
		}
		mode = info.Mode().Perm()
	case err == nil:
		mode = info.Mode().Perm()
	case !errors.Is(err, fs.ErrNotExist):
		return err
	}
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".perf-*")
	if err != nil {
		return err
	}
	defer func() { _ = os.Remove(tmp.Name()) }()
	_, err = tmp.Write(data)
	if err == nil {
		err = tmp.Chmod(mode)
	}
	if closeErr := tmp.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	return os.Rename(tmp.Name(), path)
}
