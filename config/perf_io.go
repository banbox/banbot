package config

import (
	"fmt"
	"os"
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
	inPath := fmt.Sprintf("%s/strat_perfs.yml", inDir)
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
