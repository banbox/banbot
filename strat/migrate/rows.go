package migrate

// RuleInfo describes one rule of the migrator.
type RuleInfo struct {
	ID   string
	Desc string
}

// Rules lists the rules of the migrator.
func Rules() []RuleInfo {
	return []RuleInfo{
		{RuleStratLiteral, "flat TradeStrat literal -> Spec + Handlers"},
		{RuleRefineTF, "RefineTF literal -> strat.RefineTo/RefineSplit/RefineRange"},
		{RuleOnDataPointer, "OnData callbacks take *strat.DataEvent"},
		{RuleEnterLiteral, "Orders().Open(&EnterReq{...}) / OpenOrder -> Enter(side, options)"},
		{RuleExitLiteral, "Orders().Close(&ExitReq{...}) / CloseOrders -> Exit(options)"},
		{RuleKitFuncs, "session helpers on the job -> kit functions"},
		{RuleEngineMethods, "engine methods on the job -> engine.Of(job)"},
		{RuleEngineTypes, "strat.State & co -> engine.*"},
		{RuleSDKHelpers, "BarHistory/Local -> strat.Bars/strat.Local"},
		{RuleFacet, "job methods -> Orders/Feeds/Facts/Wallet facets"},
		{RuleSide, "direction arguments -> strat.Side"},
		{RuleJobFields, "StratJob field reads -> methods"},
		{RuleJobFlagWrites, "default-value flag writes deleted"},
		{RuleBatchFlags, "BatchInOut/BatchInfo flags and dead batch callbacks deleted"},
		{RuleOnStratExit, "OnStratExit -> OnShutDown"},
		{RuleOnPairInfos, "OnPairInfos -> OnDataSubs"},
		{RuleWsSubs, "Spec WsSubs -> OnDataSubs"},
		{RuleCheckExit, "OnCheckExit returns []strat.Opt"},
		{RuleManualSite, "sites a human must change; reported with file:line"},
	}
}

// RowRules maps the Old cell of every row of the migration tables (matched by prefix) to the rule that
// implements it; a `manual:` row maps to RuleManualSite, which reports the site when it can be detected. A test
// parses bandoc/en-US/guide/strat_api_migration.md and fails when a row has no entry here or an entry matches no row.
var RowRules = map[string]string{
	"`&strat.TradeStrat{WarmupNum: 100, OnBar: f}`":                RuleStratLiteral,
	"`RefineTF: \"5m\"`":                                           RuleRefineTF,
	"`WsSubs: map[string]string{core.WsSubTrade":                   RuleWsSubs,
	"`OnData func(s, data strat.DataEvent)`":                       RuleOnDataPointer,
	"`OnInfoBar(s, e, pair, tf)`":                                  RuleManualSite,
	"`OnWsTrades` / `OnWsDepth`":                                   RuleManualSite,
	"`OnData` and `OnBar` were exclusive":                          RuleManualSite,
	"`s.Orders().Open(&strat.EnterReq{Tag: \"x\"":                  RuleEnterLiteral,
	"`s.Orders().Close(&strat.ExitReq{Tag: \"y\"":                  RuleExitLiteral,
	"`s.OpeningRange(a, n)`":                                       RuleKitFuncs,
	"`s.MinutesSinceOpen()`":                                       RuleKitFuncs,
	"`s.SetData`, `s.InitBar`":                                     RuleEngineMethods,
	"`strat.State`, `strat.NewState`":                              RuleEngineTypes,
	"`s.BarHistory()`":                                             RuleSDKHelpers,
	"`strat.ScriptHost`":                                           RuleManualSite,
	"`strat.ListStrats`":                                           RuleManualSite,
	"`s.OpenOrder` / `CloseOrders`":                                RuleFacet,
	"`s.RefKlineSub`":                                              RuleFacet,
	"`s.Rules` / `Cal`":                                            RuleFacet,
	"`s.AccountEquity`":                                            RuleFacet,
	"`s.IsWarmUpState()`":                                          RuleFacet,
	"`s.Orders().Open(&strat.EnterReq{K1: v1":                      RuleEnterLiteral,
	"`s.Orders().Close(&strat.ExitReq{K1: v1":                      RuleExitLiteral,
	"`s.Orders().Open(req)`":                                       RuleManualSite,
	"`&strat.EnterReq{...}` / `&strat.ExitReq{...}`":               RuleManualSite,
	"`engine.Of(s).…`-side code":                                   RuleManualSite,
	"`OnCheckExit: func(s *strat.StratJob, od *ormo.InOutOrder) *": RuleCheckExit,
	"`s.IsWarmUp` (field read)":                                    RuleJobFields,
	"`len(s.LongOrders)`":                                          RuleJobFields,
	"`s.LongOrders` / `s.ShortOrders` (read)":                      RuleJobFields,
	"`s.OrderNum` (read)":                                          RuleJobFields,
	"`s.EnteredNum`":                                               RuleManualSite,
	"`s.CheckMS`":                                                  RuleJobFields,
	"`s.LastBarMS`":                                                RuleJobFields,
	"`s.MaxOpenLong` / `s.MaxOpenShort` (read)":                    RuleManualSite,
	"`s.MaxOpenLong = n`":                                          RuleManualSite,
	"`s.Entrys`":                                                   RuleManualSite,
	"`s.ExgStopLoss = false`":                                      RuleManualSite,
	"`s.ExgTakeProfit = false`":                                    RuleManualSite,
	"`s.ExgStopLoss = true`":                                       RuleJobFlagWrites,
	"`s.CloseLong = false`":                                        RuleManualSite,
	"`s.LongSLPrice = p`":                                          RuleManualSite,
	"`s.LongTPPrice = p`":                                          RuleManualSite,
	"<code v-pre>Spec{BatchInOut: true}</code>":                    RuleBatchFlags,
	"`OnBatchJobs: f` without":                                     RuleBatchFlags,
	"<code v-pre>Spec{BatchInfo: true}</code>":                     RuleBatchFlags,
	"`OnBatchInfos: f` without":                                    RuleBatchFlags,
	"`OnStratExit: f` (no `OnShutDown`)":                           RuleOnStratExit,
	"`OnStratExit: f` together with":                               RuleManualSite,
	"`OnPairInfos: func(s *strat.StratJob) []*strat.PairSub":       RuleOnPairInfos,
	"`OnPairInfos: f` together with":                               RuleManualSite,
	"`PairSub` values built outside":                               RuleManualSite,
	"<code v-pre>Spec{WsSubs: []strat.WsSub":                       RuleWsSubs,
	"`strat.WsSub{...}` values":                                    RuleManualSite,
	"`s.Orders().List(d)` / `Count(d)`":                            RuleSide,
	"the same calls with `d` = `-1`":                               RuleSide,
	"the same calls with `d` = `0`":                                RuleSide,
	"the same calls with a `float64` variable `d`":                 RuleSide,
	"`Short: expr` (not a literal bool)":                           RuleManualSite,
	"`Rolled`, `SignalSid`":                                        RuleManualSite,
	"`GapNextOpen`, `GapRecoverMS`":                                RuleManualSite,
	// The `Field: x` rows of tables 3.2 and 3.3 are checked one by one by running the migrator on the row
	// (TestFieldRowsMigrate), so they need no entry here.
}
