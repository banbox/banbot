package config

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banexg/log"
	"github.com/go-viper/mapstructure/v2"
	"go.uber.org/zap"
	"gopkg.in/yaml.v3"
)

// LoadPerfsWithCoreState loads persisted strategy performance into the
// supplied runtime state.
func LoadPerfsWithCoreState(inDir string, state *core.State, perfCfg *StratPerfConfig) {
	if state == nil || perfCfg == nil || !perfCfg.Enable {
		return
	}
	loadPerfFile(filepath.Join(inDir, core.PerfFileName), state)
}

// LoadScopedPerfs loads the scores of a live run: the data directory's strat_perfs.yml, then the scope's own file
// over it, so a job the scope has not scored yet keeps the old score. On a real run the jobs still sized from the
// old file are reported once: it is not per bot, so other bots or paper runs may have written it.
func LoadScopedPerfs(dataDir string, scope core.PerfScope, state *core.State, perfCfg *StratPerfConfig) {
	if state == nil || perfCfg == nil || !perfCfg.Enable {
		return
	}
	shared := filepath.Join(dataDir, core.PerfFileName)
	fallback := loadPerfFile(shared, state)
	for key := range loadPerfFile(scope.Path(dataDir), state) {
		delete(fallback, key)
	}
	state.SetFallbackPerfs(fallback)
	if len(fallback) == 0 || !core.RealEnv(scope.Env) || !state.FirstFallbackReport() {
		return
	}
	jobs := make([]string, 0, len(fallback))
	for key, perf := range fallback {
		jobs = append(jobs, fmt.Sprintf("%s=%.5f", key, perf.Score))
	}
	slices.Sort(jobs)
	log.Warn("order sizes use scores of the shared strat_perfs.yml, which other bots or paper runs may have written; "+
		"move the file away to start these jobs at 1.0",
		zap.String("path", shared), zap.String("own_file", scope.Path(dataDir)), zap.Strings("jobs", jobs))
}

// loadPerfFile reads one score file into state and returns the jobs it names; a deleted job has a zero value.
func loadPerfFile(inPath string, state *core.State) map[string]core.JobPerf {
	named := map[string]core.JobPerf{}
	_, err_ := os.Stat(inPath)
	if err_ != nil {
		return named
	}
	data, err_ := os.ReadFile(inPath)
	if err_ != nil {
		log.Error("read strat_perfs.yml fail", zap.Error(err_))
		return named
	}
	var unpak map[string]map[string]interface{}
	err_ = yaml.Unmarshal(data, &unpak)
	if err_ != nil {
		log.Error("unmarshal strat_perfs fail", zap.Error(err_))
		return named
	}
	loadedSta := make(map[string]*core.PerfSta, len(unpak))
	loadedPerfs := make(map[string]*core.JobPerf)
	var deleted []string
	for strat, cfg := range unpak {
		sta := &core.PerfSta{}
		err_ = mapstructure.Decode(cfg, sta)
		if err_ != nil {
			log.Error(fmt.Sprintf("decode %s fail", strat), zap.Error(err_))
			continue
		}
		loadedSta[strat] = sta
		perfVal, ok := cfg["perf"]
		if ok && perfVal != nil {
			var perf = map[string]string{}
			err_ = mapstructure.Decode(perfVal, &perf)
			if err_ != nil {
				log.Error(fmt.Sprintf("decode %s.perf fail", strat), zap.Error(err_))
				continue
			}
			for pairTf, arrStr := range perf {
				if arrStr == "deleted" {
					deleted = append(deleted, fmt.Sprintf("%s_%s", strat, pairTf))
					continue
				}
				arr := strings.Split(arrStr, "|")
				if len(arr) < 3 {
					log.Error(fmt.Sprintf("decode %s.%s fail: invalid performance value", strat, pairTf))
					continue
				}
				num, _ := strconv.Atoi(arr[0])
				profit, _ := strconv.ParseFloat(arr[1], 64)
				score, _ := strconv.ParseFloat(arr[2], 64)
				loadedPerfs[fmt.Sprintf("%s_%s", strat, pairTf)] = &core.JobPerf{
					Num:       num,
					TotProfit: profit,
					Score:     score,
				}
			}
		}
	}
	state.WithPerformance(func(jobPerfs map[string]*core.JobPerf, stratPerfSta map[string]*core.PerfSta) {
		for key, sta := range loadedSta {
			stratPerfSta[key] = sta
		}
		for key, perf := range loadedPerfs {
			jobPerfs[key] = perf
		}
	})
	for _, key := range deleted {
		state.SetJobPerf(key, nil)
		named[key] = core.JobPerf{}
	}
	for key, perf := range loadedPerfs {
		named[key] = *perf
	}
	log.Info("load strat_perfs ok", zap.String("path", inPath))
	return named
}
