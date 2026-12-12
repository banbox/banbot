package strat

import (
	"cmp"
	"fmt"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/utils"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	utils2 "github.com/banbox/banexg/utils"
	"go.uber.org/zap"
	"gonum.org/v1/gonum/floats"
	"math"
	"slices"
)

type PolicyGroup struct {
	Policies []*config.RunPolicyConfig
	StartMS  int64
}

/*
RelayPolicyGroups 获取需要接力开单的策略分组

将策略按最小周期划分为多个组。组内多个策略的最小周期最大差距不能超过5倍。
用于对不同起止时间且不同周期的策略，划分不同组，提高整体效率
*/

/*
RelayPolicyGroupsWithState 获取需要接力开单的策略分组

将策略按最小周期划分为多个组。组内多个策略的最小周期最大差距不能超过5倍。
用于对不同起止时间且不同周期的策略，划分不同组，提高整体效率

It groups policies from an explicit strategy state and clock; a nil state has
no policies.
*/
func RelayPolicyGroupsWithState(state *State, symbols *orm.Catalog) []*PolicyGroup {
	if state == nil {
		return nil
	}
	if symbols == nil {
		symbols = state.Symbols
	}
	return relayPolicyGroupsWithConfig(state, state.ConfigView(), symbols, runtimeTimeMSFor(state))
}

func relayPolicyGroupsWithConfig(strategyState *State, cfg *config.Config, symbols *orm.Catalog, currentMS int64) []*PolicyGroup {
	tfScores := make(map[string]float64)
	allowTfs := allAllowTFsForState(strategyState, cfg)
	for _, tf := range allowTfs {
		tfScores[tf] = 1
	}
	// 记录每个策略的最小使用周期
	polTFs := make(map[string]int)
	var policies []*config.RunPolicyConfig
	if cfg != nil {
		policies = cfg.RunPolicy
	}
	for _, pol := range policies {
		stgy := strategyState.NewStrategy(pol)
		tf := stgy.pickTimeFrame("", tfScores)
		if tf == "" {
			continue
		}
		key := fmt.Sprintf("%s:%s", pol.ID(), tf)
		if _, ok := polTFs[key]; ok {
			continue
		}
		minTfSecs := utils2.TFToSecs(tf)
		if stgy.OnPairInfos != nil || stgy.OnDataSubs != nil {
			job := &StratJob{
				Strat:         stgy,
				TimeFrame:     tf,
				symbols:       symbols,
				strategyState: strategyState,
			}
			job.DataHub = newJobDataHub(job)
			infos := CollectDataSubs(job)
			for _, it := range infos {
				curSecs := utils2.TFToSecs(it.TimeFrame)
				if curSecs < minTfSecs {
					minTfSecs = curSecs
				}
			}
		}
		polTFs[key] = minTfSecs
	}
	if len(polTFs) == 0 {
		return nil
	}
	// 按周期从小到大排序
	items := make([]*core.StrInt64, 0, len(polTFs))
	for name, secs := range polTFs {
		items = append(items, &core.StrInt64{
			Str: name,
			Int: int64(secs),
		})
	}
	slices.SortFunc(items, func(a, b *core.StrInt64) int {
		if order := cmp.Compare(a.Int, b.Int); order != 0 {
			return order
		}
		return cmp.Compare(a.Str, b.Str)
	})
	// 当某个周期与组内最小周期倍率超过5倍，则归为新的组
	curGpId := 0
	gp := make(map[string]int)
	lastTfSecs := items[0].Int
	for _, it := range items {
		if it.Int > lastTfSecs*5 {
			curGpId += 1
			lastTfSecs = it.Int
		}
		gp[it.Str] = curGpId
	}
	// 计算每个分组开始时间
	curTime := currentMS
	polGroups := make([]*PolicyGroup, 0, curGpId+1)
	for i := 0; i <= curGpId; i++ {
		polGroups = append(polGroups, &PolicyGroup{StartMS: math.MaxInt64})
	}
	for _, pol := range policies {
		stgy := strategyState.NewStrategy(pol)
		tf := stgy.pickTimeFrame("", tfScores)
		if tf == "" {
			continue
		}
		idx := gp[fmt.Sprintf("%s:%s", pol.ID(), tf)]
		g := polGroups[idx]
		tfSecs := int64(utils2.TFToSecs(tf) * 1000)
		g.StartMS = min(g.StartMS, curTime-tfSecs*int64(stgy.orderBarMax()))
		g.Policies = append(g.Policies, pol)
	}
	return polGroups
}

// CalcPairTfScoresWithState calculates the K-line quality score of each
// instrument/timeframe (计算交易对各维度K线质量分数) using the supplied runtime strategy
// configuration, symbol state and exchange. The result is keyed by sid.
func CalcPairTfScoresWithState(state *State, symbols *orm.Catalog, exchange banexg.BanExchange, pairs []*orm.Instrument) (map[int32]map[string]float64, *errs.Error) {
	if state == nil {
		return nil, errs.NewMsg(core.ErrRunTime, "strategy state is required to score strategy pairs")
	}
	if symbols == nil {
		symbols = state.Symbols
	}
	return calcPairTfScoresWithConfig(state, state.ConfigView(), symbols, exchange, runtimeTimeMSFor(state), pairs)
}

// pairScoreVenue returns the venue an instrument is scored on: exchange when given, else the data venue of the
// market of the instrument (the runtime's only market for an instrument no market lists).
func pairScoreVenue(strategyState *State, symbols *orm.Catalog, exchange banexg.BanExchange, pair *orm.Instrument) (banexg.BanExchange, *errs.Error) {
	venue := exchange
	if venue == nil && symbols != nil {
		venue = symbols.SIDExchange(pair.ID)
	}
	if venue == nil && strategyState != nil && strategyState.Markets.Len() == 1 {
		venue = strategyState.Markets.First().DataExchange()
	}
	if venue == nil {
		return nil, errs.NewMsg(core.ErrExgNotInit,
			"no market of this runtime serves %s: a venue is required to score strategy pairs", pair.Symbol)
	}
	return venue, nil
}

func calcPairTfScoresWithConfig(strategyState *State, cfg *config.Config, symbols *orm.Catalog, exchange banexg.BanExchange, endMS int64, pairs []*orm.Instrument) (map[int32]map[string]float64, *errs.Error) {
	pairTfScores := make(map[int32]map[string]float64)
	allowTfs, allowErr := allAllowTFsForStateChecked(strategyState, cfg)
	if allowErr != nil {
		return pairTfScores, allowErr
	}
	if len(allowTfs) == 0 {
		return pairTfScores, errs.NewMsg(core.ErrBadConfig, "run_timeframes is required in config")
	}
	wsModeTf := ""
	for _, v := range allowTfs {
		tfSecs := utils2.TFToSecs(v)
		if tfSecs < 60 {
			wsModeTf = v
			break
		}
	}
	if wsModeTf != "" {
		for _, pair := range pairs {
			pairTfScores[pair.ID] = map[string]float64{wsModeTf: 1.0}
		}
		return pairTfScores, nil
	}
	// every instrument is scored on the venue of its market; exchange, when given, is the one venue of all of them.
	// A symbol is unique inside one venue, so the venue's symbol names the instrument back.
	type venueGroup struct {
		symbols  []string
		bySymbol map[string]*orm.Instrument
	}
	groups := map[banexg.BanExchange]*venueGroup{}
	var venues []banexg.BanExchange
	for _, pair := range pairs {
		venue, venueErr := pairScoreVenue(strategyState, symbols, exchange, pair)
		if venueErr != nil {
			return pairTfScores, venueErr
		}
		group := groups[venue]
		if group == nil {
			group = &venueGroup{bySymbol: make(map[string]*orm.Instrument)}
			groups[venue] = group
			venues = append(venues, venue)
		}
		if _, dup := group.bySymbol[pair.Symbol]; !dup {
			group.symbols = append(group.symbols, pair.Symbol)
		}
		group.bySymbol[pair.Symbol] = pair
	}
	var curVenue banexg.BanExchange
	handle := func(pair, timeFrame string, arr []*banexg.Kline, adjs []*orm.AdjInfo) {
		ins := groups[curVenue].bySymbol[pair]
		if ins == nil {
			return
		}
		tfScores, ok := pairTfScores[ins.ID]
		if !ok {
			tfScores = make(map[string]float64)
			pairTfScores[ins.ID] = tfScores
		}
		pipChg, err := curVenue.PriceOnePip(pair)
		if err != nil {
			log.Error("PriceOnePip fail", zap.String("pair", pair), zap.Float64("pip", pipChg))
			return
		}
		score := float64(1)
		if len(arr) > 0 && pipChg > 0 {
			arr = orm.ApplyAdj(adjs, arr, core.AdjFront, 0, 0)
			calcScore := calcKlineScore(arr, pipChg, 3)
			if !math.IsNaN(calcScore) {
				score = calcScore
			}
		}
		tfScores[timeFrame] = score
	}
	backNum := 600
	options := orm.NewKlineRuntimeOptions(strategyState.Core, cfg, endMS, strategyStorage(symbols))
	for _, tf := range allowTfs {
		for _, venue := range venues {
			curVenue = venue
			err := orm.FastBulkOHLCVWithSymbolStateAndOptions(symbols, venue, groups[venue].symbols, tf, 0, endMS, backNum, handle, options)
			if err != nil {
				return pairTfScores, err
			}
		}
	}
	return pairTfScores, nil
}

/*
calcKlineScore
Calculate the quality of K-line. Used to eliminate trading pairs with too small changes and insufficient volatility; or calculate the best cycle of trading pairs. The threshold of 0.8 is more appropriate

Price change: four prices are the same -1 point; bar change = minimum change unit -1 point 40% weight
Average weighted entity share: 30% weight
Bar overlap ratio score, the entity part of a bar, the overlap interval of the entity range of the previous two bars, the ratio of the current bar entity, the lower the score, the higher the weight, 30% weight

计算K线质量。用于淘汰变动太小，波动不足的交易对；或计算交易对的最佳周期。阈值取0.8较合适

	价格变动：四价相同-1分；bar变动=最小变动单位-1分 40%权重
	平均加权实体占比：30%权重
	Bar重合比率分数，某个bar的实体部分，与前两个bar的实体范围重合区间，占当前bar实体的比率，越低分数越高，30%权重
*/
func calcKlineScore(arr []*banexg.Kline, pipChg float64, prevNum int) float64 {
	totalLen := len(arr)
	pipScore := float64(len(arr))
	solidRates := make([]float64, 0, len(arr))
	overlaps := make([]float64, 0, len(arr))
	olWeightSum, solWeightSum := float64(0), float64(0)
	var pRanges = make([]float64, prevNum*2)
	var nextIdx int
	var cMin, cMax float64
	for i, bar := range arr {
		chgRate := (bar.High - bar.Low) / pipChg
		if chgRate == 0 || chgRate == 1 {
			pipScore -= 1
		} else if chgRate == 2 {
			pipScore -= 0.3
		}
		cMin, cMax = bar.Low, bar.High
		barLen := cMax - cMin
		weight := barLen / cMax
		if cMin != cMax {
			rate := math.Abs(bar.Open-bar.Close) / barLen
			solidRates = append(solidRates, rate*weight)
			solWeightSum += weight
		}
		if i >= prevNum && cMin != cMax {
			pMax, pMin := slices.Max(pRanges), slices.Min(pRanges)
			// Calculate the overlap rate between the current bar and the previous n bars
			// 计算当前bar与前面n个bar的重合率
			olRate := max(min(cMax, pMax)-max(cMin, pMin), 0) / barLen
			overlaps = append(overlaps, olRate*weight)
			olWeightSum += weight
		}
		pRanges[nextIdx] = cMin
		pRanges[nextIdx+1] = cMax
		nextIdx = (nextIdx + 2) % (prevNum * 2)
	}
	// Price Change Unit Fraction
	// 价格变动单位分数
	chgScore := math.Pow(pipScore/float64(totalLen), 2)
	// Entity proportion
	// 实体部分占比分数
	jRateScore := floats.Sum(solidRates) / solWeightSum
	jRateScore = 1 - math.Pow(1-jRateScore, 2)
	// Calculate the overlap rate score with the previous n bars
	// 计算与前面n个bar重合率分数
	overlapScore := 1 - floats.Sum(overlaps)/olWeightSum
	overlapScore = 1 - math.Pow(1-overlapScore, 3)
	return chgScore*0.4 + jRateScore*0.3 + overlapScore*0.3
}

func allAllowTFsForState(strategyState *State, cfg *config.Config) []string {
	tfs, err := allAllowTFsForStateChecked(strategyState, cfg)
	if err != nil {
		panic(config.CoerceBadParamError(nil, err))
	}
	return tfs
}

func allAllowTFsForStateChecked(strategyState *State, cfg *config.Config) ([]string, *errs.Error) {
	var runTimeframes []string
	var policies []*config.RunPolicyConfig
	if cfg != nil {
		runTimeframes = cfg.RunTimeframes
		policies = cfg.RunPolicy
	}
	var groups = [][]string{runTimeframes}
	for _, pol := range policies {
		policy := pol
		if pol.Dirt == "any" {
			policy = pol.Clone()
			policy.Dirt = ""
		}
		stagy, err := strategyState.NewStrategyChecked(policy)
		if err != nil {
			return nil, err
		}
		if stagy == nil {
			continue
		}
		if len(pol.RunTimeframes) > 0 {
			// The configured time period takes precedence over the hard-coded policy period.
			// 配置的时间周期优先级高于策略写死的
			groups = append(groups, pol.RunTimeframes)
		} else {
			groups = append(groups, stagy.RunTimeFrames)
		}
	}
	return utils.UnionArr(groups...), nil
}
