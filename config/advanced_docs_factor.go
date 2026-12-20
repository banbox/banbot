package config

import "maps"

// advDocsFactor describes the keys of a factor run_policy entry (engine: factor) and of the nested sections
// the factor engine reads: expressions, bindings, decision, prices, combo, research, snapshot, universe,
// manifest, costs, chunks and labels.
func advDocsFactor() map[string]advDoc {
	docs := map[string]advDoc{}
	for _, part := range []map[string]advDoc{advDocsFactorPolicy(), advDocsFactorExpressions(), advDocsFactorDecision(), advDocsFactorManifest()} {
		maps.Copy(docs, part)
	}
	return docs
}

// advDocsFactorPolicy covers the keys written flat in a factor run_policy entry.
func advDocsFactorPolicy() map[string]advDoc {
	return map[string]advDoc{
		"factor.archive": {
			En: `Path of one immutable archive file replayed as the only input chunk (relative to the declaring config file, confined to the data directory). Shorthand for a single entry of chunks; when set, data.archive is ignored for this policy.`,
			Zh: `作为唯一输入分块回放的不可变归档文件路径（相对声明它的配置文件，且限制在数据目录内）。是 chunks 只有一项时的简写；设置后该策略不再使用 data.archive。`,
		},
		"factor.chunks": {
			En: `List of archive replay ranges, each {path, from, to}. Ranges must be strictly ordered and must not overlap; omit the key to read from the database instead.`,
			Zh: `归档回放区间列表，每项为 {path, from, to}。区间必须严格按时间递增且互不重叠；省略则改为从数据库读取。`,
		},
		"factor.snapshot": {
			En: `Declares the lineage of the input data (universe, SID map, schemas, source versions, visibility). For an archive run missing parts are derived by scanning the file; for database storage the engine fills them.`,
			Zh: `声明输入数据的谱系（宇宙、SID 映射、schema、数据源版本、可见性）。归档回放缺失的部分由扫描文件推导，数据库存储则由引擎自动填充。`,
		},
		"factor.combo": {
			En: `How the expression output columns are merged into one score per asset. A non-empty method here replaces expressions.combine entirely; omitted, the expressions.combine setting (default equal weights) applies.`,
			Zh: `把各表达式输出列合成为每个标的一个分数的方式。这里设置了 method 就会整体覆盖 expressions.combine；省略则使用 expressions.combine（默认等权）。`,
		},
		"factor.portfolio": {
			En: `Turns scores into target positions: builder, long/short size, notional, rebalance, selection, holding, transition and allocation rules. Its keys are listed under the portfolio section.`,
			Zh: `把分数转成目标持仓：构建器、多空数量与名义额、调仓、选股、持仓、过渡与资金分配规则。具体键见 portfolio 分区。`,
		},
		"factor.decision": {
			En: `Decision cadence and fill window: grid interval and delay, order latency and expiry, pending bound, and source-event decisions. Defaults come from run_timeframes.`,
			Zh: `决策节奏与成交窗口：网格间隔与延迟、下单延迟与有效期、在途上限，以及源事件决策。默认值来自 run_timeframes。`,
		},
		"factor.research": {
			En: `Research output settings: forward-return labels, how long to wait for a label to mature, and whether per-decision panel rows are written.`,
			Zh: `研究输出设置：未来收益标签、等待标签成熟的时长，以及是否输出每次决策的面板行。`,
		},
		"factor.manifest": {
			En: `Reproducibility manifest that identifies the run: currency, code revision, parameters and costs. Plan hash, universe version, visibility policy and latency assumption are overwritten by the engine at run time.`,
			Zh: `标识本次运行的可复现清单：币种、代码版本、参数与成本。因子计划哈希、宇宙版本、可见性策略和延迟假设由引擎在运行时覆盖，写了也无效。`,
		},
		"factor.prices": {
			En: `Price stream {source, timeframe, field} that supplies mark and fill quotes. Omitted, a database run uses 1m close for events mode and the decision-timeframe close otherwise; an archive run uses the tick stream when present.`,
			Zh: `提供标价与成交报价的价格流 {source, timeframe, field}。省略时：数据库回放在 events 模式用 1m 收盘价，其他模式用决策周期收盘价；归档回放有 tick 流时用 tick。`,
		},
		"factor.funding_source": {
			En: `Name of the data source that carries funding-rate records. Required when the funding policy is required-stream or storage; defaults to the built-in funding_rate source for database runs and to a source named funding in an archive.`,
			Zh: `承载资金费率记录的数据源名。资金费政策为 required-stream 或 storage 时必须有；数据库回放默认取内置 funding_rate 源，归档回放默认取名为 funding 的源。`,
		},
		"factor.initial_nav": {
			En: `Starting net asset value of the strategy, in the manifest currency. Defaults to wallet_amounts of that currency, else 10000; scaled by capital_weight when one is set.`,
			Zh: `策略的初始净值，单位为 manifest 币种。默认取 wallet_amounts 中该币种的金额，没有则为 10000；设置了 capital_weight 时按其比例缩放。`,
		},
		"factor.max_records": {
			En: `Upper bound on input records a replay keeps in memory (positive integer, default 500000). data.max_records, when set, overrides it.`,
			Zh: `回放在内存中保留的输入记录数上限（正整数，默认 500000）。设置了 data.max_records 时以后者为准。`,
		},
		"factor.definition": {
			En: `Name of a registered Go factor definition to run. Mutually exclusive with expressions; defaults to the policy name when neither is given, and is ignored for expression strategies.`,
			Zh: `要运行的已注册 Go 因子定义名。与 expressions 互斥；两者都不写时默认取策略名，表达式策略不使用它。`,
		},
		"factor.expressions": {
			En: `Inline factor formulas: timeframe, data bindings, parameters, intermediate lets, named outputs and the combine rule. Mutually exclusive with a Go definition; its timeframe must equal run_timeframes.`,
			Zh: `内联因子公式：周期、数据绑定、参数、中间量 lets、命名输出和合成规则。与 Go 定义互斥；其 timeframe 必须与 run_timeframes 一致。`,
		},
		"factor.option_expiry_source": {
			En: `Name of the data source whose records settle option expiries. Only valid for events-mode replay with paper accounting; the source must differ from the price and funding sources, and live trading rejects it.`,
			Zh: `驱动期权到期结算的数据源名。仅 events 模式的纸面账户回放可用，且必须不同于价格源和资金费源；实盘不接受。`,
		},
		"factor.terminal_settlement_source": {
			En: `Name of the data source whose records settle instruments at final delivery. Only valid for events or weights replay; must differ from the price, funding and option-expiry sources, and live trading rejects it.`,
			Zh: `驱动标的终局交割结算的数据源名。仅 events 或 weights 回放可用，且必须不同于价格源、资金费源和期权到期源；实盘不接受。`,
		},
		"factor.pit_min_universe_ratio": {
			En: `Weights-mode point-in-time guard: instruments without input at a decision are dropped and the decision goes on while at least this share of the last accepted universe survives. 0 means 0.5 (and at least 2 names), a negative value disables the reduction, values above 1 are rejected.`,
			Zh: `Weights 模式的时点保护：决策网格上缺输入的标的被剔除，只要存活比例不低于上次被接受决策的该比例，决策就继续。0 表示 0.5（且至少 2 个标的），负数关闭剔除，大于 1 会报错。`,
		},
		"factor.pit_delist_penalty_bps": {
			En: `Extra adverse cost in basis points of notional charged when a held instrument drops out of the point-in-time universe and is closed at its last mark; refunded if its data later resumes. 0 means 100, a negative value turns it off.`,
			Zh: `持仓标的退出时点宇宙并按最后标价平仓时额外扣除的不利成本，单位为名义额的基点；若其数据之后恢复则退回。0 表示 100，负数关闭。`,
		},
		"factor.universe": {
			En: `Rolling liquidity universe: re-ranks the pairs candidate list by visible trading value at each reconstitution and trades only the top names. Cannot be combined with rolling_universe; can also be set under portfolio.`,
			Zh: `滚动流动性宇宙：在每次重选时按可见成交额对 pairs 候选重新排名，只交易靠前的品种。不能与 rolling_universe 同时设置，也可写在 portfolio 下。`,
		},
		"factor.screen": {
			En: `Stock-selection funnel applied at every decision: steps filter the candidates one after another, then rank and top keep the best N. Written in the same expression language as expressions; narrows the investable and tradable set to the selected instruments.`,
			Zh: `每次决策时执行的选股漏斗：steps 逐步过滤候选，再由 rank 与 top 保留排名靠前的 N 个。使用与 expressions 相同的表达式语言，并把可投资与可交易集合收窄为选出的品种。`,
		},
		"screen.steps": {
			En: `Ordered filter steps (at most 32). Each step keeps the instruments whose expression value is valid and greater than 0; instruments without a valid value are dropped and counted as invalid.`,
			Zh: `按顺序执行的过滤步骤（至多 32 步）。每步保留表达式取值有效且大于 0 的品种；没有有效取值的品种被剔除并计入 invalid。`,
		},
		"screen.rank": {
			En: `Ranking applied after the steps; must be set together with top.`,
			Zh: `过滤步骤之后的排名规则，必须与 top 同时设置。`,
		},
		"screen.top": {
			En: `Number of instruments kept after ranking; must be set together with rank.`,
			Zh: `排名后保留的品种数，必须与 rank 同时设置。`,
		},
		"screen.detail": {
			En: `true also writes the instrument list remaining after each step into the screen-funnel diagnostic of every decision; false (default) writes only the counts.`,
			Zh: `为 true 时在每次决策的 screen-funnel 诊断中同时输出各步之后剩余的品种名单；默认 false 只输出数量。`,
		},
		"screen_step.name": {
			En: `Step name, [a-z][a-z0-9_]* with at most 32 characters; rank is reserved and the name must not collide with an expressions output. The step is compiled as the column screen_<name>.`,
			Zh: `步骤名称，格式 [a-z][a-z0-9_]*，至多 32 个字符；rank 为保留名，且不能与 expressions 的输出重名。该步编译为 screen_<名称> 列。`,
		},
		"screen_step.expr": {
			En: `Condition expression of the step; an instrument passes when the value is valid and greater than 0.`,
			Zh: `该步的条件表达式；取值有效且大于 0 的品种通过。`,
		},
		"screen_rank.expr": {
			En: `Expression whose value ranks the instruments that passed all steps; compiled as the column screen_rank.`,
			Zh: `对通过全部步骤的品种进行排名的表达式，编译为 screen_rank 列。`,
		},
		"screen_rank.order": {
			En: `Ranking direction: desc (default when empty) keeps the largest values, asc the smallest.`,
			Zh: `排名方向：desc（留空时的默认）保留取值最大的，asc 保留取值最小的。`,
		},
		"factor.rolling_universe": {
			En: `Alias of universe, with identical keys and behavior. Setting both universe and rolling_universe is an error.`,
			Zh: `universe 的别名，键和行为完全相同。同时设置 universe 与 rolling_universe 会报错。`,
		},
	}
}

// advDocsFactorExpressions covers expressions, binding, combo, prices and the research section.
func advDocsFactorExpressions() map[string]advDoc {
	return map[string]advDoc{
		"expressions.schema_version": {
			En: `Version of the expression spec format. Must be 1; any other value fails compilation.`,
			Zh: `表达式规格的格式版本。必须为 1，其他值会导致编译失败。`,
		},
		"expressions.timeframe": {
			En: `Decision timeframe of the formulas (for example 1h). Must equal the strategy's run_timeframes; filled from it when omitted.`,
			Zh: `公式的决策周期（如 1h）。必须与策略的 run_timeframes 一致；省略时取自它。`,
		},
		"expressions.bindings": {
			En: `Map of alias to data binding. Formulas read a raw field as field(alias, name), so each alias names a source, timeframe and sampling rule.`,
			Zh: `别名到数据绑定的映射。公式用 field(别名, 字段名) 读取原始字段，因此每个别名都要指明数据源、周期和采样规则。`,
		},
		"expressions.params": {
			En: `Named finite numbers that formulas reference as param.name, so a tunable constant lives in one place.`,
			Zh: `公式中以 param.名称 引用的具名有限数值，使可调常量集中在一处。`,
		},
		"expressions.lets": {
			En: `Named intermediate formulas that outputs and other lets can reference. Every let is validated even if unused, but only those reachable from outputs are computed.`,
			Zh: `具名的中间公式，可被 outputs 和其他 lets 引用。每个 let 即使未被使用也会校验，但只有 outputs 能触达的部分才会计算。`,
		},
		"expressions.outputs": {
			En: `Map of output column name to formula text; at least one is required. Each output is a score column that combine merges into the final per-asset score.`,
			Zh: `输出列名到公式文本的映射，至少要有一个。每个输出是一列分数，由 combine 合成为每个标的的最终分数。`,
		},
		"expressions.combine": {
			En: `Merges the output columns into one score. Same keys as combo; when columns is omitted every non-reserved output is used, and when method is omitted equal weights apply.`,
			Zh: `把各输出列合成为一个分数。键与 combo 相同；省略 columns 时使用全部非保留输出，省略 method 时等权。`,
		},
		"binding.source": {
			En: `Data source the alias reads, for example kline or funding_rate. Required and non-blank.`,
			Zh: `该别名读取的数据源，如 kline 或 funding_rate。必填且不能为空。`,
		},
		"binding.timeframe": {
			En: `Native timeframe of the source rows (for example 1h, 1d, or event for non-periodic sources). Required; if it differs from the decision timeframe, sampling must be asof.`,
			Zh: `数据源行的原生周期（如 1h、1d，非周期源用 event）。必填；与决策周期不同时必须使用 asof 采样。`,
		},
		"binding.sampling": {
			En: `How source rows meet the decision grid. Omitted or source-events reads the row of the current event and needs the same timeframe as the decision; asof and asof-latest are equivalent and take the latest visible row no older than max_age_ms.`,
			Zh: `源数据行与决策网格的对齐方式。省略或 source-events 读取当前事件的行，且要求与决策周期相同；asof 与 asof-latest 等效，取当时可见且不超过 max_age_ms 的最新一行。`,
		},
		"binding.max_age_ms": {
			En: `Maximum age in milliseconds of an as-of observation before the stream becomes invalid. Must be positive for asof sampling and 0 for source-events.`,
			Zh: `as-of 观测允许的最大陈旧时间，单位毫秒，超过后该数据流无效。asof 采样必须为正，source-events 必须为 0。`,
		},
		"combo.method": {
			En: `Weighting scheme across columns. equal averages them, fixed uses weights as given, history-* weight by matured historical IC / rank IC / ICIR / EWMA from the label. Live trading accepts only equal and fixed.`,
			Zh: `各列之间的加权方式。equal 为等权，fixed 直接使用 weights，history-* 按标签上已成熟的历史 IC / 秩 IC / ICIR / EWMA 加权。实盘只接受 equal 和 fixed。`,
		},
		"combo.columns": {
			En: `Output columns to combine. For expressions, defaults to every output that is not a reserved portfolio column; each name must be an existing output with no repeats.`,
			Zh: `参与合成的输出列。表达式策略默认取所有非保留的组合列输出；每个名称必须是已有输出且不能重复。`,
		},
		"combo.weights": {
			En: `Column name to weight map. Required for every column with method fixed and for the fixed fallback; fixed weights are used as written and are not normalized.`,
			Zh: `列名到权重的映射。method 为 fixed 或 fallback 为 fixed 时，每一列都必须提供；固定权重按原值使用，不会归一化。`,
		},
		"combo.min_samples": {
			En: `History methods: minimum number of matured IC cross sections a column needs before it gets a weight (0 or 1 both mean 1). Columns below it are skipped.`,
			Zh: `历史方法：某列获得权重前所需的已成熟 IC 截面数下限（0 与 1 都表示 1）。不足的列被跳过。`,
		},
		"combo.min_pairs": {
			En: `History methods: minimum number of valid assets a cross section needs to count as an IC sample (effective minimum is 2). Smaller cross sections are ignored.`,
			Zh: `历史方法：一个截面要计入 IC 样本所需的有效标的数下限（实际下限为 2）。更小的截面被忽略。`,
		},
		"combo.min_confidence": {
			En: `History methods: minimum |mean IC| / standard error (a t-like statistic, non-negative) a column must reach to keep its weight. 0 disables the check.`,
			Zh: `历史方法：某列保留权重所需的 |平均 IC| / 标准误（类 t 统计量，非负）下限。0 表示不检查。`,
		},
		"combo.decay": {
			En: `Smoothing factor alpha in [0, 1] of history-ewma, applied to each new IC sample. 0 means 0.2; ignored by other methods.`,
			Zh: `history-ewma 的平滑系数 alpha，取值 0 到 1，作用于每个新的 IC 样本。0 表示 0.2；其他方法忽略。`,
		},
		"combo.direction": {
			En: `History methods: signed (default) lets negatively predictive columns carry negative weight; positive clamps negative weights to 0.`,
			Zh: `历史方法：signed（默认）允许预测方向为负的列带负权重；positive 把负权重截为 0。`,
		},
		"combo.fallback": {
			En: `What a history method does when no column has enough qualified history: equal (default) uses equal weights, fixed uses weights, error aborts. A diagnostic is emitted when a fallback applies.`,
			Zh: `历史方法在没有任何列拥有足够合格历史时的处理：equal（默认）用等权，fixed 用 weights，error 直接报错。使用回退时会产生诊断。`,
		},
		"combo.label": {
			En: `Name of the declared research label whose matured returns feed the IC history. Omitted with several labels, the shortest horizon is used (ties by name); it must be a declared label.`,
			Zh: `为 IC 历史提供已成熟收益的研究标签名。声明了多个标签而省略时取最短期限（同期限按名称排序）；必须是已声明的标签。`,
		},
		"prices.source": {
			En: `Data source that provides prices, for example kline or tick. Required in the final price stream; filled from the run when omitted.`,
			Zh: `提供价格的数据源，如 kline 或 tick。最终价格流必须有它；省略时由运行推导。`,
		},
		"prices.timeframe": {
			En: `Timeframe of the price stream (for example 1m, or event for tick). Events mode and live trading accept only event or 1m. A coarse stream makes fills land on the next bar, usually past the expiry window.`,
			Zh: `价格流的周期（如 1m，tick 用 event）。events 模式和实盘只接受 event 或 1m。周期过粗会让成交落在下一根 K 线，通常已超过有效期。`,
		},
		"prices.field": {
			En: `Field read from each price row as the quote value, for example close for klines or price for ticks. Required in the final price stream.`,
			Zh: `从每条价格记录读取作为报价的字段，如 K 线用 close、tick 用 price。最终价格流必须有它。`,
		},
		"research.labels": {
			En: `List of forward-return label specs {name, kind, horizon, overlapping, periods_per_year}. Omitted, one executable-return label per decision interval is used; an empty list is allowed only without research mode or history combos.`,
			Zh: `未来收益标签列表，每项含 name、kind、horizon、overlapping、periods_per_year。省略时每个决策周期默认一个 executable-return 标签；空列表仅在没有 research 模式和历史合成时允许。`,
		},
		"research.label_wait_ms": {
			En: `Extra milliseconds to wait past a label's horizon for its ending quote before the label is given up as unresolved. Non-negative, default 0.`,
			Zh: `在标签期限之后额外等待其结束报价的毫秒数，超过则该标签记为未完成。非负，默认 0。`,
		},
		"research.quantiles": {
			En: `Number of factor-value buckets of the evaluation, 2 to 50, default 5. Changes only the evaluation report, not the strategy.`,
			Zh: `评估中因子值分层的桶数，2 到 50，默认 5。只改变评估报告，不改变策略。`,
		},
		"research.lags": {
			En: `Execution delays to scan, as a list of positive integers counted in decisions (sorted and deduplicated on load, at most 32 values, each at most 1000). Each lag measures the factor value that many decisions old against the current label. Empty (default) keeps no frames.`,
			Zh: `要扫描的执行延迟，为以决策次数计的正整数列表（加载时排序去重，最多 32 个，每个不超过 1000）。每个延迟度量更早那么多次决策的因子值对当前标签的预测力。空（默认）不保留任何帧。`,
		},
		"research.group": {
			En: `Mapping {source, field} naming the DataSeries field that holds each instrument's group (sector, board...), bound like group.demean(x, "source", "field") and read as of every decision. NULL or missing means no group. Default none.`,
			Zh: `映射 {source, field}，指定保存每个标的所属分组（行业、板块等）的 DataSeries 字段，绑定方式与 group.demean(x, "source", "field") 相同，按每次决策时刻读取。NULL 或缺失表示无分组。默认不分组。`,
		},
		"research_group.source": {
			En: `Data source of the group field, for example the source that carries industry labels. Required; it is subscribed for every instrument at the decision timeframe and read as of each decision.`,
			Zh: `分组字段所在的数据源，如提供行业标签的数据源。必填；会按决策周期为所有标的订阅，并按每次决策时刻读取。`,
		},
		"research_group.field": {
			En: `Field of that source that names the group; strings, integers and other scalars are kept readable, NULL is no group. Required.`,
			Zh: `该数据源中给出分组名的字段；字符串、整数等标量按可读形式保留，NULL 表示无分组。必填。`,
		},
		"research.panel": {
			En: `all (default) writes one panel row per instrument and column at every decision; none writes no panel rows. Events, summary and ledger numbers are unaffected.`,
			Zh: `all（默认）在每次决策为每个标的和列输出一行面板；none 不输出面板行。事件、汇总和账本数字不受影响。`,
		},
	}
}

// advDocsFactorDecision covers the decision, universe, costs, snapshot and snapshot_universe sections and the chunk and label entries.
func advDocsFactorDecision() map[string]advDoc {
	return map[string]advDoc{
		"decision.interval_ms": {
			En: `Length of one decision grid step in milliseconds. Defaults to the run_timeframes bar length and must stay positive; with expressions it must equal the expressions timeframe.`,
			Zh: `一个决策网格步长，单位毫秒。默认等于 run_timeframes 的 K 线时长且必须为正；使用表达式时须与表达式 timeframe 一致。`,
		},
		"decision.delay_ms": {
			En: `Milliseconds between the grid time and the moment the decision is made; data stays visible only up to that cutoff. 0 (default) decides at the grid; must be 0 with source_event_decisions.`,
			Zh: `从网格时刻到实际做出决策的毫秒数，数据只在该截止时间之前可见。默认 0 表示在网格时刻决策；启用 source_event_decisions 时必须为 0。`,
		},
		"decision.latency_ms": {
			En: `Delay in milliseconds between a decision and the first quote it can fill at. Must be positive, default 1.`,
			Zh: `从决策到可成交的第一个报价之间的延迟，单位毫秒。必须为正，默认 1。`,
		},
		"decision.expiry_ms": {
			En: `Milliseconds after the decision during which a target can still fill; fills use quotes between latency_ms and expiry_ms. Must exceed latency_ms, default 60000.`,
			Zh: `决策之后目标仍可成交的毫秒数，成交只使用 latency_ms 到 expiry_ms 之间的报价。必须大于 latency_ms，默认 60000。`,
		},
		"decision.max_pending": {
			En: `Maximum number of label evaluations awaiting their ending quote at once (positive, default 64). Exceeding it aborts the replay.`,
			Zh: `同时等待结束报价的标签评估个数上限（正数，默认 64）。超过会中止回放。`,
		},
		"decision.source_event_decisions": {
			En: `true makes decisions fire when a closed bar of decision.source/timeframe is published instead of on a fixed clock grid. Needs both decision.source and timeframe, zero delay_ms, and is rejected for live trading.`,
			Zh: `true 表示决策在 decision.source/timeframe 的已闭合 K 线发布时触发，而不是按固定时钟网格。需要同时写 decision.source 与 timeframe、delay_ms 为 0，实盘不接受。`,
		},
		"decision.source": {
			En: `Data source whose closed bars clock the decisions. Allowed and required only when source_event_decisions is true.`,
			Zh: `其已闭合 K 线驱动决策的数据源。仅在 source_event_decisions 为 true 时允许且必填。`,
		},
		"decision.timeframe": {
			En: `Timeframe of the clock source whose closed bars trigger decisions. Allowed and required only when source_event_decisions is true.`,
			Zh: `驱动决策的时钟源的周期。仅在 source_event_decisions 为 true 时允许且必填。`,
		},
		"universe.mode": {
			En: `rolling_liquid_top (alias liquid_top) ranks candidates by trailing quote volume and keeps the top_n; members (alias index_members) takes every eligible member of group without ranking; static turns the rolling universe off. Left empty, a config with top_n counts as rolling_liquid_top and one with only group or exclude_groups as members.`,
			Zh: `rolling_liquid_top（别名 liquid_top）按回看窗口内的成交额对候选排名并保留前 top_n；members（别名 index_members）按 group 成分取全部合格品种、不排名；static 关闭滚动宇宙。留空时写了 top_n 按 rolling_liquid_top 处理，只写 group 或 exclude_groups 按 members 处理。`,
		},
		"universe.group": {
			En: `Membership group id (for example index:000300.SH) the universe is restricted to, read point-in-time at every decision grid. Required (or exclude_groups) for members; with rolling_liquid_top it ranks only inside the group; not allowed with static.`,
			Zh: `把宇宙限定在该成分分组内（如 index:000300.SH），每个决策网格按时点读取。members 模式必须写 group 或 exclude_groups 之一；与 rolling_liquid_top 同用时只在成分内排名；static 模式不能带它。`,
		},
		"universe.exclude_groups": {
			En: `Membership groups whose members are removed from the universe (for example flag:risk_warning), read point-in-time at every decision grid. Blank entries are ignored, duplicates dropped; not allowed with static.`,
			Zh: `要从宇宙中剔除其成分的分组（如 flag:risk_warning），每个决策网格按时点读取。空白项忽略、重复项去重；static 模式不能带它。`,
		},
		"universe.top_n": {
			En: `Number of names kept at each reconstitution, 1 to 10000. Required for rolling_liquid_top; must not be set with static.`,
			Zh: `每次重选保留的品种数，1 到 10000。rolling_liquid_top 必填；static 下不能设置。`,
		},
		"universe.lookback_days": {
			En: `Trailing window in days over which trading value is summed (the quote field, falling back to close times volume). Default 30; mutually exclusive with lookback_bars.`,
			Zh: `累计成交额的回看窗口，单位天（取 quote 字段，缺失时回退为 close 乘 volume）。默认 30；与 lookback_bars 互斥。`,
		},
		"universe.lookback_bars": {
			En: `Same trailing window counted in decision-timeframe bars instead of days. Mutually exclusive with lookback_days.`,
			Zh: `以决策周期的 K 线根数代替天数的回看窗口。与 lookback_days 互斥。`,
		},
		"universe.min_listing_days": {
			En: `Minimum visible listing span in days before a candidate may enter. Default 14, -1 disables; mutually exclusive with min_age_bars.`,
			Zh: `候选入选前所需的最短可见上市天数。默认 14，-1 表示关闭；与 min_age_bars 互斥。`,
		},
		"universe.min_age_bars": {
			En: `Same minimum listing span counted in decision-timeframe bars. -1 disables; mutually exclusive with min_listing_days.`,
			Zh: `以决策周期 K 线根数计的最短上市跨度。-1 表示关闭；与 min_listing_days 互斥。`,
		},
		"universe.reconstitute_days": {
			En: `Days between universe re-rankings. Default 30 when no reconstitution key is set; exactly one of reconstitute_days, reconstitute_bars and schedule may be given.`,
			Zh: `两次宇宙重排之间的天数。没有任何重选键时默认 30；reconstitute_days、reconstitute_bars、schedule 三者只能写一个。`,
		},
		"universe.reconstitute_bars": {
			En: `Re-ranking interval counted in decision-timeframe bars. Exclusive with reconstitute_days and schedule.`,
			Zh: `以决策周期 K 线根数计的重排间隔。与 reconstitute_days、schedule 互斥。`,
		},
		"universe.schedule": {
			En: `Re-rank on calendar boundaries instead of a fixed interval: daily, weekly (ISO week) or monthly, all in UTC. Exclusive with reconstitute_days and reconstitute_bars.`,
			Zh: `按日历边界而非固定间隔重排：daily、weekly（ISO 周）或 monthly，均按 UTC。与 reconstitute_days、reconstitute_bars 互斥。`,
		},
		"universe.always_include": {
			En: `Symbols that stay in the universe regardless of rank, written as full symbols or bare bases such as BTC. Blank entries are rejected, duplicates are dropped.`,
			Zh: `无论排名都保留在宇宙中的品种，可写完整符号或 BTC 这样的基础币种。空白项会报错，重复项会去重。`,
		},
		"costs.fee_rate": {
			En: `Trading fee as a fraction of traded notional (0.001 is 0.1%), charged on every fill in replay. Non-negative, default 0; also used to price turnover in label evaluation.`,
			Zh: `交易手续费，按成交名义额的比例（0.001 即 0.1%），回放中每笔成交都收取。非负，默认 0；评估标签时也用它折算换手成本。`,
		},
		"costs.slippage_rate": {
			En: `Adverse price slippage as a fraction of the quote on every fill. Must be at least 0 and below 1, default 0; also counted in label evaluation costs.`,
			Zh: `每笔成交相对报价的不利滑点比例。须大于等于 0 且小于 1，默认 0；评估标签时也计入成本。`,
		},
		"costs.funding_policy": {
			En: `How funding is handled: explicit-zero declares none, required-stream needs a funding stream (funding_source), storage reads the built-in funding_rate source from the database. Must be stated for database replay.`,
			Zh: `资金费处理方式：explicit-zero 显式声明没有，required-stream 需要资金费数据流（funding_source），storage 从数据库读取内置 funding_rate 源。数据库回放必须显式声明。`,
		},
		"costs.funding_apr": {
			En: `Approximate annual funding for weights-mode books, in percent per year (10 means 10%), accrued on the net long notional between marks; 0 is off. Ignored when funding_policy uses a real stream.`,
			Zh: `weights 模式账本的近似年化资金费，单位为百分比/年（10 即 10%），按多空净多头名义额在标价之间计提；0 表示关闭。funding_policy 使用真实数据流时忽略。`,
		},
		"snapshot.grid_time": {
			En: `Logical decision grid time in epoch milliseconds. Overwritten by the engine at every decision, so a configured value has no effect on a run.`,
			Zh: `逻辑决策网格时刻（毫秒时间戳）。引擎在每次决策时覆盖它，写入的值对运行没有影响。`,
		},
		"snapshot.decision_time": {
			En: `Visibility cutoff of a snapshot in epoch milliseconds. Overwritten by the engine at every decision, so a configured value has no effect on a run.`,
			Zh: `快照的可见性截止时间（毫秒时间戳）。引擎在每次决策时覆盖它，写入的值对运行没有影响。`,
		},
		"snapshot.replay_time": {
			En: `Any non-zero value makes visibility also require the local ingest time of each row to be within the cutoff (replay what the system actually knew); the value itself is replaced by the decision time. 0 (default) ignores ingest time.`,
			Zh: `任何非零值都会让可见性额外要求每行的本地接收时间不晚于截止时间（复现系统当时实际知道的内容），值本身会被替换为决策时间。默认 0 不考虑接收时间。`,
		},
		"snapshot.universe": {
			En: `Asset pools of the run (investable, reference, tradable, evaluation, tracked) with a version label. For an archive run omitted pools default to every SID found in the file.`,
			Zh: `运行使用的标的池（可投资、参照、可交易、评估、跟踪）及版本标签。归档回放省略时默认取文件中出现的所有 SID。`,
		},
		"snapshot.sid_map": {
			En: `Map of SID to stable symbol name; every SID in the pools needs an entry. Missing entries of an archive are derived from its records.`,
			Zh: `SID 到稳定品种名的映射，池中每个 SID 都必须有对应项。归档缺失的映射由其记录推导。`,
		},
		"snapshot.schemas": {
			En: `Map of source name to schema hash; rows of a source without a declared schema are rejected. Derived from archive field types when omitted.`,
			Zh: `数据源名到 schema 哈希的映射；未声明 schema 的数据源其行会被拒绝。省略时由归档字段类型推导。`,
		},
		"snapshot.source_versions": {
			En: `Map of source name to expected data version; a row carrying a different version is rejected. Derived from the archive when omitted.`,
			Zh: `数据源名到期望数据版本的映射；版本不同的行会被拒绝。省略时由归档推导。`,
		},
		"snapshot.adjustment_version": {
			En: `Label of the price adjustment applied to the data, recorded in the manifest lineage. Defaults to raw (unadjusted).`,
			Zh: `数据所用价格复权方式的标签，记录在 manifest 谱系中。默认 raw（未复权）。`,
		},
		"snapshot.visibility_policy": {
			En: `Point-in-time rule deciding which row revisions are visible. Defaults to available-at for an archive; database storage takes it from data.pit_policy.`,
			Zh: `决定哪些行的修订可见的时点规则。归档默认 available-at；数据库存储取自 data.pit_policy。`,
		},
		"snapshot_universe.version": {
			En: `Identifier of this universe, required for a snapshot and recorded in the manifest. An archive run without one gets archive-static.`,
			Zh: `该宇宙的标识，快照必需并记录在 manifest 中。归档回放未写时取 archive-static。`,
		},
		"snapshot_universe.investable": {
			En: `SIDs the strategy may hold; the pool targets are built from and the one reduced when data goes missing. Each must exist in sid_map.`,
			Zh: `策略可以持有的 SID，即目标持仓所基于的池，也是数据缺失时被缩减的池。每个都必须出现在 sid_map 中。`,
		},
		"snapshot_universe.reference": {
			En: `SIDs used as the population for cross-sectional statistics (ranks, z-scores). May include assets that are not investable, such as a benchmark.`,
			Zh: `作为截面统计（排名、标准化）总体的 SID，可包含不可投资的标的，例如基准。`,
		},
		"snapshot_universe.tradable": {
			En: `SIDs that can be traded on the execution side. The production assembly sets it equal to investable.`,
			Zh: `执行侧可以交易的 SID。生产装配中与 investable 相同。`,
		},
		"snapshot_universe.evaluation": {
			En: `SIDs scored by research labels and IC evaluation, and written to the panel. The production assembly sets it equal to investable.`,
			Zh: `参与研究标签与 IC 评估并写入面板的 SID。生产装配中与 investable 相同。`,
		},
		"snapshot_universe.tracked": {
			En: `SIDs whose quotes are followed for position monitoring even when not investable. Each needs a sid_map entry.`,
			Zh: `即使不可投资也要跟踪报价以监控持仓的 SID。每个都需要 sid_map 映射。`,
		},
		"snapshot_universe.static": {
			En: `true marks the membership as fixed, which the manifest flags as a survivorship-bias risk; it is ignored once a rolling universe is enabled.`,
			Zh: `true 表示成员固定，manifest 会据此标注幸存者偏差风险；启用滚动宇宙后忽略。`,
		},
		"chunk.path": {
			En: `Archive file of this chunk, relative to the declaring config file and confined to the data directory. Required; the file must exist and be non-empty.`,
			Zh: `该分块的归档文件，相对声明它的配置文件，且限制在数据目录内。必填；文件必须存在且非空。`,
		},
		"chunk.from": {
			En: `Replay start of the chunk in epoch milliseconds. Defaults to the earliest event time in the file; chunks must be strictly increasing.`,
			Zh: `该分块回放的起点（毫秒时间戳）。默认取文件中最早的事件时间；各分块必须严格递增。`,
		},
		"chunk.to": {
			En: `Replay end of the chunk in epoch milliseconds, not before from. Defaults to the latest event time in the file.`,
			Zh: `该分块回放的终点（毫秒时间戳），不得早于 from。默认取文件中最晚的事件时间。`,
		},
		"label.name": {
			En: `Unique name of the label, referenced by combo.label. Required and must not repeat; the default label is named after the decision timeframe.`,
			Zh: `标签的唯一名称，由 combo.label 引用。必填且不能重复；默认标签以决策周期命名。`,
		},
		"label.kind": {
			En: `executable-return measures the return from the first fillable quote after the decision, close-to-close from the decision time itself. The archival pipeline currently accepts only executable-return.`,
			Zh: `executable-return 衡量从决策后第一个可成交报价起的收益，close-to-close 从决策时刻本身起算。当前归档流程只接受 executable-return。`,
		},
		"label.horizon": {
			En: `Forward-return span in milliseconds; the label matures that long after its start quote. Required and positive.`,
			Zh: `未来收益的跨度，单位毫秒；标签在起始报价之后该时长成熟。必填且为正。`,
		},
		"label.overlapping": {
			En: `true declares that horizons overlap consecutive decisions; the manifest then warns that ICIR is descriptive and not an independent-sample significance claim.`,
			Zh: `true 声明期限与相邻决策重叠；manifest 会据此提示 ICIR 只是描述性统计，不能当作独立样本的显著性结论。`,
		},
		"label.periods_per_year": {
			En: `Number of horizon-length periods in a year, used to annualize the label's statistics. Required and positive; the default label derives it from the instruments' trading calendar.`,
			Zh: `一年中包含多少个该期限长度的周期，用于年化标签统计。必填且为正；默认标签由标的交易日历推导。`,
		},
	}
}

// advDocsFactorManifest covers the manifest section.
func advDocsFactorManifest() map[string]advDoc {
	return map[string]advDoc{
		"manifest.currency": {
			En: `Settlement currency of the run; every execution instrument must settle in it. Defaults to the root base_currency, else USD.`,
			Zh: `本次运行的结算币种，所有执行标的都必须以它结算。默认取根配置 base_currency，没有则为 USD。`,
		},
		"manifest.code_revision": {
			En: `Code revision recorded in the manifest identity. Defaults to the running program version; must not be empty.`,
			Zh: `记录在 manifest 标识中的代码版本。默认取当前程序版本，不能为空。`,
		},
		"manifest.factor_plan_hash": {
			En: `Hash of the compiled factor plan. Overwritten by the engine from the plan at run time, so a configured value has no effect.`,
			Zh: `已编译因子计划的哈希。引擎运行时按计划覆盖，写入的值无效。`,
		},
		"manifest.universe_version": {
			En: `Universe version label in the manifest. Overwritten from snapshot.universe.version at run time, so a configured value has no effect.`,
			Zh: `manifest 中的宇宙版本标签。运行时按 snapshot.universe.version 覆盖，写入的值无效。`,
		},
		"manifest.visibility_policy": {
			En: `Visibility policy in the manifest. Overwritten from snapshot.visibility_policy at run time, so a configured value has no effect.`,
			Zh: `manifest 中的可见性策略。运行时按 snapshot.visibility_policy 覆盖，写入的值无效。`,
		},
		"manifest.execution_mode": {
			En: `Execution mode in the manifest. Overwritten with the actual run mode (research, weights, events or trade), so a configured value has no effect.`,
			Zh: `manifest 中的执行模式。运行时被实际模式（research、weights、events 或 trade）覆盖，写入的值无效。`,
		},
		"manifest.latency_assumption": {
			En: `Text describing the latency assumptions in the manifest. Regenerated from delay_ms, latency_ms and the replay settings at run time, so a configured value has no effect.`,
			Zh: `manifest 中描述延迟假设的文本。运行时由 delay_ms、latency_ms 和回放设置重新生成，写入的值无效。`,
		},
		"manifest.static_universe": {
			En: `Whether the universe is fixed. Recomputed at run time from the snapshot universe and the rolling universe, so a configured value has no effect.`,
			Zh: `宇宙是否固定。运行时根据快照宇宙与滚动宇宙重新计算，写入的值无效。`,
		},
		"manifest.combo": {
			En: `Combination settings recorded in the manifest. Replaced at run time by the effective combo, so set combo or expressions.combine instead.`,
			Zh: `记录在 manifest 中的合成设置。运行时被实际生效的 combo 替换，请改用 combo 或 expressions.combine 设置。`,
		},
		"manifest.portfolio": {
			En: `Portfolio definition recorded in the manifest (same keys as the portfolio section). The strategy-level portfolio key is applied after it and takes precedence; prefer setting portfolio directly.`,
			Zh: `记录在 manifest 中的组合定义（键与 portfolio 分区相同）。策略层的 portfolio 键在其之后应用并优先生效，建议直接设置 portfolio。`,
		},
		"manifest.labels": {
			En: `Label specs of the run; the same list as research.labels, and either spelling sets it. Defaults to one executable-return label per decision interval.`,
			Zh: `本次运行的标签规格，与 research.labels 是同一个列表，任一写法都生效。默认每个决策周期一个 executable-return 标签。`,
		},
		"manifest.parameters": {
			En: `Named numeric parameters recorded in the manifest identity. The policy params are merged into it and win on a name clash.`,
			Zh: `记录在 manifest 标识中的具名数值参数。策略的 params 会合并进来，重名时以 params 为准。`,
		},
		"manifest.costs": {
			En: `Trading costs and funding policy of the run: fee_rate, slippage_rate, funding_policy and funding_apr. The account execution funding_policy overrides the funding policy here.`,
			Zh: `本次运行的交易成本与资金费政策：fee_rate、slippage_rate、funding_policy、funding_apr。账户 execution 的 funding_policy 会覆盖这里的资金费政策。`,
		},
		"manifest.snapshots": {
			En: `Snapshot lineage references recorded in the manifest. For archive runs the engine appends one per chunk (content digest, schemas, source versions); each reference needs an id, digest, schemas and source versions.`,
			Zh: `记录在 manifest 中的快照谱系引用。归档回放时引擎为每个分块追加一项（内容摘要、schema、数据源版本）；每项都需要 id、摘要、schemas 与 source versions。`,
		},
	}
}
