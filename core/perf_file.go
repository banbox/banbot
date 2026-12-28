package core

import (
	"fmt"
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

// Path is the scope's score file: <dataDir>/strat_perfs/<bot>.<env>.<account>.yml.
func (p PerfScope) Path(dataDir string) string {
	name := escapePerfPart(p.Bot) + "." + escapePerfPart(p.Env) + "." + escapePerfPart(p.Account) + ".yml"
	return filepath.Join(dataDir, "strat_perfs", name)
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

// DumpPerfs writes the scores to <outDir>/strat_perfs.yml (backtest results).
func (s *State) DumpPerfs(outDir string) {
	if s == nil {
		return
	}
	s.dumpPerfs(filepath.Join(outDir, PerfFileName))
}

// DumpScopedPerfs writes the scores of a live run to the file of its scope; no other file is touched.
func (s *State) DumpScopedPerfs(dataDir string, scope PerfScope) {
	if s == nil {
		return
	}
	s.dumpPerfs(scope.Path(dataDir))
}

func (s *State) dumpPerfs(path string) {
	jobPerfs, stratPerfSta := s.PerformanceSnapshot()
	perfs := make(map[string]map[string]string)
	for key, pf := range jobPerfs {
		if pf == nil {
			continue
		}
		// KeyStratSidTf: the strategy name may hold "_" itself, sid and timeframe do not.
		cut := strings.LastIndex(key, "_")
		if cut > 0 {
			cut = strings.LastIndex(key[:cut], "_")
		}
		if cut < 0 {
			continue
		}
		data, ok := perfs[key[:cut]]
		if !ok {
			data = make(map[string]string)
			perfs[key[:cut]] = data
		}
		data[key[cut+1:]] = fmt.Sprintf("%v|%.5f|%.5f", pf.Num, pf.TotProfit, pf.Score)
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
		log.Error("marshal strat_perfs fail", zap.Error(err))
		return
	}
	if err := replaceFile(path, data); err != nil {
		log.Error("save strat_perfs fail", zap.Error(err))
		return
	}
	log.Info("dump strat_perfs ok", zap.String("path", path))
}

// replaceFile writes a file through a temporary one, so a reader or a concurrent writer never sees half of it.
func replaceFile(path string, data []byte) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, filepath.Base(path)+".*")
	if err != nil {
		return err
	}
	defer func() { _ = os.Remove(tmp.Name()) }()
	_, err = tmp.Write(data)
	if err == nil {
		err = tmp.Chmod(0o644)
	}
	if closeErr := tmp.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	return os.Rename(tmp.Name(), path)
}
