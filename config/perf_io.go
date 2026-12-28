package config

import (
	"fmt"
	"os"
	"path/filepath"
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
// over it, so a job or strategy the scope has not written yet keeps the old score.
func LoadScopedPerfs(dataDir string, scope core.PerfScope, state *core.State, perfCfg *StratPerfConfig) {
	if state == nil || perfCfg == nil || !perfCfg.Enable {
		return
	}
	LoadPerfsWithCoreState(dataDir, state, perfCfg)
	loadPerfFile(scope.Path(dataDir), state)
}

func loadPerfFile(inPath string, state *core.State) {
	_, err_ := os.Stat(inPath)
	if err_ != nil {
		return
	}
	data, err_ := os.ReadFile(inPath)
	if err_ != nil {
		log.Error("read strat_perfs.yml fail", zap.Error(err_))
		return
	}
	var unpak map[string]map[string]interface{}
	err_ = yaml.Unmarshal(data, &unpak)
	if err_ != nil {
		log.Error("unmarshal strat_perfs fail", zap.Error(err_))
		return
	}
	loadedSta := make(map[string]*core.PerfSta, len(unpak))
	loadedPerfs := make(map[string]*core.JobPerf)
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
	log.Info("load strat_perfs ok", zap.String("path", inPath))
}
