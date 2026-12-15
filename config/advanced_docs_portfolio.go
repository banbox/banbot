package config

func advDocsPortfolio() map[string]advDoc {
	return map[string]advDoc{
		// portfolio: the portfolio block of a factor run_policy.
		"portfolio.builder": {
			En: "Name of a registered portfolio builder that produces the ideal weights; omitted means the built-in top-bottom-k-v1 (top/bottom K by score) or, when sub-blocks/policy are set, the lifecycle policy.",
			Zh: "已注册的组合构造器名称，由它产出理想权重；省略时使用内置 top-bottom-k-v1（按分数取头尾 K 个），配置了 policy 或子块时则走生命周期策略。",
		},
		"portfolio.k": {
			En: "Positions per side (an integer count, default 10 in the entry config). Used by top-bottom-k-v1, and as long_k/short_k of the lifecycle policy when no selection block is given; must be positive for those paths.",
			Zh: "每侧持仓数量（整数，入口默认 10）。top-bottom-k-v1 使用它；生命周期策略在未配置 selection 块时把它作为 long_k/short_k，这些路径下必须为正。",
		},
		"portfolio.long_notional": {
			En: "Long side budget as a fraction of the strategy NAV (default 0.5). The sum of long and short budgets must be positive; 0 disables the long side.",
			Zh: "多头侧预算，占策略净值的比例（默认 0.5）。多空预算之和必须为正；0 表示不做多。",
		},
		"portfolio.short_notional": {
			En: "Short side budget as a fraction of the strategy NAV (default 0.5). 0 disables the short side.",
			Zh: "空头侧预算，占策略净值的比例（默认 0.5）。0 表示不做空。",
		},
		"portfolio.long_min_score": {
			En: "Absolute score gate for longs: only assets with score >= this value qualify. Omitted means no gate; an explicit 0 is a real gate. Overridden by selection.long_min_score.",
			Zh: "多头绝对分数门槛：仅分数 >= 该值的标的可入选。省略表示不设门槛，显式 0 是有效门槛；selection.long_min_score 优先。",
		},
		"portfolio.short_max_score": {
			En: "Absolute score gate for shorts: only assets with score <= this value qualify. Omitted means no gate; an explicit 0 is a real gate. Overridden by selection.short_max_score.",
			Zh: "空头绝对分数门槛：仅分数 <= 该值的标的可入选。省略表示不设门槛，显式 0 是有效门槛；selection.short_max_score 优先。",
		},
		"portfolio.unfilled_slot_policy": {
			En: "What happens when gates leave slots unfilled: cash gives each chosen asset budget/K and keeps the rest in cash; rescale spreads the side budget over the chosen assets (still limited by asset_cap). Overridden by selection.unfilled_slot_policy.",
			Zh: "门槛导致名额未满时的处理：cash 每个入选标的各得预算/K，余额留作现金；rescale 把该侧预算平摊给实际入选标的（仍受 asset_cap 限制）。selection.unfilled_slot_policy 优先。",
		},
		"portfolio.asset_cap": {
			En: "Maximum absolute weight of a single asset as a NAV fraction; 0 disables. Copied to allocation.asset_cap when that is unset.",
			Zh: "单个标的的最大绝对权重（占净值比例），0 表示不限制。allocation.asset_cap 未设时以此为准。",
		},
		"portfolio.drift_threshold": {
			En: "Drift buffer in [0,1) as a NAV fraction: a held position whose weight is within this distance of the new target keeps its exact quantity instead of trading. 0 disables; rebalance/allocation drift_threshold take precedence.",
			Zh: "漂移缓冲，范围 [0,1)，按净值比例：持仓权重与新目标差距小于该值时保持原数量不调仓。0 表示关闭；rebalance/allocation 中的 drift_threshold 优先。",
		},
		"portfolio.mode": {
			En: "How a target replaces the previous one: full (default) treats assets absent from the new target as zero weight; patch only changes the assets it lists and leaves the others as they are.",
			Zh: "新目标如何替换旧目标：full（默认）把新目标中缺席的标的视为权重 0 并平仓；patch 只更新列出的标的，其余保持不变。",
		},
		"portfolio.policy": {
			En: "Portfolio policy name. lifecycle-v1 is the built-in policy (selection, allocation, holding, transition, constraints); it is implied when rebalance/selection/holding/transition/allocation blocks are set and no policy_params. Any other name is a custom registered policy.",
			Zh: "组合策略名称。lifecycle-v1 为内置策略（选股、分配、持有、过渡、约束）；配置了 rebalance/selection/holding/transition/allocation 子块且无 policy_params 时默认即为它。其它名称对应自定义已注册策略。",
		},
		"portfolio.policy_params": {
			En: "Free-form parameters passed verbatim to a custom policy; requires an explicit policy name and must be valid JSON-compatible values with finite numbers. Not used by lifecycle-v1.",
			Zh: "原样传给自定义策略的参数映射；必须显式指定 policy，数值须有限。内置 lifecycle-v1 不使用。",
		},
		"portfolio.rebalance": {
			En: "Rebalance schedule block of the lifecycle policy (see rebalance keys); omitted means every bar.",
			Zh: "生命周期策略的调仓节奏子块（见 rebalance 各键）；省略时每根 K 线都调仓。",
		},
		"portfolio.selection": {
			En: "Selection block of the lifecycle policy: how many assets per side, score gates, retention and grouping (see selection keys).",
			Zh: "生命周期策略的选股子块：每侧数量、分数门槛、保留与分组限制（见 selection 各键）。",
		},
		"portfolio.holding": {
			En: "Holding rules block: minimum/maximum holding period, stops, adoption of existing positions and cooldown (see holding keys).",
			Zh: "持有规则子块：最短/最长持有期、止损、既有持仓接管与冷却（见 holding 各键）。",
		},
		"portfolio.transition": {
			En: "Transition block: how deselected assets exit and how weights move toward a new target (see transition keys); omitted means direct.",
			Zh: "过渡子块：被淘汰标的如何退出、权重如何向新目标移动（见 transition 各键）；省略时为 direct。",
		},
		"portfolio.allocation": {
			En: "Allocation block: how each side's budget is split among chosen assets, plus portfolio constraints (see allocation keys); omitted means equal weight.",
			Zh: "分配子块：每侧预算如何分给入选标的，以及组合约束（见 allocation 各键）；省略时等权。",
		},
		"portfolio.universe": {
			En: "Rolling liquidity universe reconstitution (mode, top_n, lookback, schedule, always_include); cannot be combined with rolling_universe.",
			Zh: "滚动流动性宇宙重组配置（mode、top_n、回看窗口、调整节奏、always_include）；不能与 rolling_universe 同时设置。",
		},
		"portfolio.rolling_universe": {
			En: "Alias of universe in this block; setting both is an error.",
			Zh: "本块内 universe 的别名；与 universe 同时设置会报错。",
		},

		// rebalance
		"rebalance.every_bars": {
			En: "Rebalance every N base decision bars (N >= 1). Mutually exclusive with duration and calendar; when none of the three is set it defaults to 1.",
			Zh: "每 N 根基础决策 K 线调仓一次（N >= 1）。与 duration、calendar 互斥；三者都未设置时默认为 1。",
		},
		"rebalance.anchor": {
			En: "Epoch anchor of the bar/duration schedule in Unix milliseconds (default 0). Rounds are counted from it, so the same anchor reproduces the same rebalance grid regardless of data start; not allowed with calendar.",
			Zh: "按 K 线数/时长调仓的绝对锚点，Unix 毫秒（默认 0）。轮次从该时间起算，相同锚点下调仓网格与数据起点无关；不能与 calendar 同用。",
		},
		"rebalance.phase": {
			En: "Offset of the schedule in bars (0 <= phase < every_bars, default 0), shifting which bar of each interval is the rebalance bar; not allowed with calendar.",
			Zh: "调仓节奏的偏移，单位为 K 线数（0 <= phase < every_bars，默认 0），决定每个周期内哪一根触发调仓；不能与 calendar 同用。",
		},
		"rebalance.duration": {
			En: "Rebalance interval as a positive Go duration string such as 4h or 90m, measured on the anchor grid. Mutually exclusive with every_bars and calendar.",
			Zh: "调仓间隔，正的 Go 时长字符串（如 4h、90m），在 anchor 网格上计量。与 every_bars、calendar 互斥。",
		},
		"rebalance.calendar": {
			En: "Civil-calendar schedule: daily, weekly (ISO week) or monthly; rebalances on the first bar of each new day/week/month in timezone. Requires calendar_version; mutually exclusive with every_bars and duration.",
			Zh: "按日历调仓：daily、weekly（ISO 周）或 monthly，在 timezone 内每个新的日/周/月的第一根 K 线调仓。必须同时给出 calendar_version；与 every_bars、duration 互斥。",
		},
		"rebalance.calendar_version": {
			En: "Required version label of the calendar definition when calendar is set. It is only recorded in the policy identity (no effect on timing): change it to mark a new calendar rule set.",
			Zh: "设置 calendar 时必填的日历规则版本标签。它只计入策略身份，不影响调仓时点；规则变更时改变它以区分版本。",
		},
		"rebalance.timezone": {
			En: "IANA timezone used to cut days/weeks/months for calendar schedules (default UTC); only meaningful with calendar.",
			Zh: "calendar 调仓切分日/周/月所用的 IANA 时区（默认 UTC）；仅在设置 calendar 时有意义。",
		},
		"rebalance.drift_threshold": {
			En: "Drift buffer in [0,1) as a NAV fraction: a same-direction held position within this distance of its target keeps its exact quantity. 0 disables; must equal allocation.drift_threshold when both are set.",
			Zh: "漂移缓冲，范围 [0,1)，按净值比例：同向持仓与目标差距小于该值时保持原数量。0 表示关闭；与 allocation.drift_threshold 同时设置时必须相等。",
		},

		// selection
		"selection.long_k": {
			En: "Number of long positions (integer >= 0). Mutually exclusive with long_quantile; falls back to portfolio.k when the whole selection block is absent.",
			Zh: "多头持仓数量（整数 >= 0）。与 long_quantile 互斥；整个 selection 块缺省时取 portfolio.k。",
		},
		"selection.short_k": {
			En: "Number of short positions (integer >= 0). Mutually exclusive with short_quantile.",
			Zh: "空头持仓数量（整数 >= 0）。与 short_quantile 互斥。",
		},
		"selection.long_quantile": {
			En: "Long side as a fraction in (0,1] of the valid scored assets (rounded up); replaces long_k and cannot be combined with it.",
			Zh: "多头数量按有效打分标的的比例 (0,1] 计算（向上取整）；取代 long_k，二者不能同时设置。",
		},
		"selection.short_quantile": {
			En: "Short side as a fraction in (0,1] of the valid scored assets (rounded up); replaces short_k and cannot be combined with it.",
			Zh: "空头数量按有效打分标的的比例 (0,1] 计算（向上取整）；取代 short_k，二者不能同时设置。",
		},
		"selection.long_min_score": {
			En: "Absolute score gate for longs: candidates with score below it are not chosen. Omitted means no gate; an explicit 0 is a real gate. Retained incumbents must also pass it.",
			Zh: "多头绝对分数门槛：分数低于它的候选不入选。省略表示不设门槛，显式 0 是有效门槛；被保留的旧持仓同样需要通过。",
		},
		"selection.short_max_score": {
			En: "Absolute score gate for shorts: candidates with score above it are not chosen. Omitted means no gate; an explicit 0 is a real gate. Retained incumbents must also pass it.",
			Zh: "空头绝对分数门槛：分数高于它的候选不入选。省略表示不设门槛，显式 0 是有效门槛；被保留的旧持仓同样需要通过。",
		},
		"selection.unfilled_slot_policy": {
			En: "Sizing when fewer assets than slots are chosen: cash divides the side budget by the requested count and keeps the unused part in cash; rescale divides by the chosen count so the side is fully invested. Omitted means cash if a score gate is set, otherwise rescale.",
			Zh: "入选数量少于名额时的权重：cash 按名额数均分预算，未用部分留作现金；rescale 按实际入选数均分，使该侧满仓。省略时设了分数门槛则为 cash，否则为 rescale。",
		},
		"selection.retain_rank": {
			En: "Hysteresis in ranks (integer, 0 = off): a held asset still ranked within the top retain_rank of its side stays selected even if it fell out of the top K; retained incumbents take slots from the weakest new picks.",
			Zh: "名次滞后保留（整数，0 表示关闭）：已持有标的只要仍在本侧前 retain_rank 名内，即使跌出前 K 也继续保留，并挤掉最弱的新入选标的。",
		},
		"selection.dropout": {
			En: "Limits turnover (integer, 0 = off): of the held assets that fell out of the selection, only the dropout weakest are actually dropped per round; the rest keep their last weight.",
			Zh: "限制换手（整数，0 表示关闭）：被选股淘汰的持仓中，每轮只真正剔除最弱的 dropout 个，其余保持上次权重。",
		},
		"selection.group_quota": {
			En: "Map from group name to the maximum number of chosen assets of that group per side; needs visible group labels for the assets.",
			Zh: "分组名到每侧最多入选数量的映射；要求标的有可见的分组标签。",
		},
		"selection.missing_scores": {
			En: "Behavior when fewer valid scores exist than slots: skip (default) skips this selection and keeps existing positions; shrink selects fewer assets; cash targets all cash.",
			Zh: "有效分数少于名额时的行为：skip（默认）跳过本次选股并保持现有持仓；shrink 少选几个；cash 目标全部转为现金。",
		},

		// holding
		"holding.min_bars": {
			En: "Minimum holding in decision bars: a deselected asset is kept until it has been held this long (stops and forced exits still apply). Not combinable with min_duration; with cohort transition it must not exceed period_bars.",
			Zh: "最短持有的决策 K 线数：被淘汰的标的须持有满该时长才会退出（止损与强制退出不受限）。不能与 min_duration 同用；cohort 过渡下不得超过 period_bars。",
		},
		"holding.max_bars": {
			En: "Maximum holding in decision bars: an asset held this long is force-exited (and enters cooldown). Not combinable with max_duration; must be >= min_bars.",
			Zh: "最长持有的决策 K 线数：持有满该时长后强制退出（并进入冷却）。不能与 max_duration 同用；须 >= min_bars。",
		},
		"holding.min_duration": {
			En: "Minimum holding as a positive Go duration string (such as 24h); same role as min_bars in wall-clock time. Not combinable with min_bars or cohort transition.",
			Zh: "最短持有时长，正的 Go 时长字符串（如 24h），含义同 min_bars 但按时间计。不能与 min_bars 或 cohort 过渡同用。",
		},
		"holding.max_duration": {
			En: "Maximum holding as a positive Go duration string (such as 72h); same role as max_bars in wall-clock time. Not combinable with max_bars; must be >= min_duration.",
			Zh: "最长持有时长，正的 Go 时长字符串（如 72h），含义同 max_bars 但按时间计。不能与 max_bars 同用；须 >= min_duration。",
		},
		"holding.stop_loss_pct": {
			En: "Stop loss as a price fraction in [0,1) from the entry price (0.05 = 5%, default 0 = off); triggers a forced exit and cooldown.",
			Zh: "相对入场价的止损比例，价格比例，范围 [0,1)（0.05 表示 5%，默认 0 关闭）；触发后强制退出并进入冷却。",
		},
		"holding.trailing_stop_pct": {
			En: "Trailing stop as a price fraction in [0,1) from the most favorable price since entry (0.05 = 5%, default 0 = off); triggers a forced exit and cooldown.",
			Zh: "相对入场后最有利价格的移动止损比例，价格比例，范围 [0,1)（0.05 表示 5%，默认 0 关闭）；触发后强制退出并进入冷却。",
		},
		"holding.by_asset": {
			En: "Per-asset overrides of the holding rules, keyed by asset name; each entry accepts min_bars, max_bars, min_duration, max_duration, stop_loss_pct, trailing_stop_pct, and an explicit 0 overrides the base value.",
			Zh: "按标的名称覆盖持有规则的映射；每项可含 min_bars、max_bars、min_duration、max_duration、stop_loss_pct、trailing_stop_pct，显式 0 同样会覆盖基础值。",
		},
		"holding.adopt": {
			En: "How to treat positions found at start whose fill time is unknown: adopt counts them as opened now; reject (default) fails when min/max holding rules need an age for them.",
			Zh: "对启动时已存在但成交时间未知的持仓的处理：adopt 视为此刻开仓；reject（默认）在配置了最短/最长持有规则而无法确定持仓年龄时报错。",
		},
		"holding.cooldown_bars": {
			En: "Bars an asset is barred from re-entry after a forced exit (stop, risk, maximum holding), as an integer >= 0 (default 0 = may re-enter on the next round).",
			Zh: "标的被强制退出（止损、风控、最长持有）后禁止再次入场的 K 线数，整数 >= 0（默认 0，下一轮即可再入选）。",
		},

		// holding_asset: entries of holding.by_asset
		"holding_asset.min_bars": {
			En: "Per-asset minimum holding in bars; overrides the base value (and clears the base min_duration for this asset); explicit 0 turns it off. Not combinable with min_duration in the same entry.",
			Zh: "该标的的最短持有 K 线数；覆盖基础值（并清除基础 min_duration），显式 0 表示关闭。同一项内不能与 min_duration 同用。",
		},
		"holding_asset.max_bars": {
			En: "Per-asset maximum holding in bars; overrides the base value (and clears the base max_duration for this asset); explicit 0 turns it off. Not combinable with max_duration in the same entry.",
			Zh: "该标的的最长持有 K 线数；覆盖基础值（并清除基础 max_duration），显式 0 表示关闭。同一项内不能与 max_duration 同用。",
		},
		"holding_asset.min_duration": {
			En: "Per-asset minimum holding as a Go duration string; overrides the base value (and clears the base min_bars for this asset).",
			Zh: "该标的的最短持有时长（Go 时长字符串）；覆盖基础值（并清除基础 min_bars）。",
		},
		"holding_asset.max_duration": {
			En: "Per-asset maximum holding as a Go duration string; overrides the base value (and clears the base max_bars for this asset).",
			Zh: "该标的的最长持有时长（Go 时长字符串）；覆盖基础值（并清除基础 max_bars）。",
		},
		"holding_asset.stop_loss_pct": {
			En: "Per-asset stop loss as a price fraction in [0,1) from entry; overrides the base value, explicit 0 turns it off for this asset.",
			Zh: "该标的的止损比例，相对入场价的价格比例，范围 [0,1)；覆盖基础值，显式 0 表示对该标的关闭。",
		},
		"holding_asset.trailing_stop_pct": {
			En: "Per-asset trailing stop as a price fraction in [0,1) from the best price since entry; overrides the base value, explicit 0 turns it off for this asset.",
			Zh: "该标的的移动止损比例，相对入场后最有利价格的价格比例，范围 [0,1)；覆盖基础值，显式 0 表示对该标的关闭。",
		},

		// transition
		"transition.mode": {
			En: "How selections change: direct (default) flattens a deselected asset at once; linear-exit and geometric scale it out over several rounds; target-step moves every weight a fraction alpha toward the target each round; cohort splits the book into staggered batches that each live period_bars.",
			Zh: "持仓如何变化：direct（默认）被淘汰即一次性平仓；linear-exit、geometric 分多轮缩减；target-step 每轮把各权重向目标移动 alpha 比例；cohort 把仓位拆成错开的多批，每批存活 period_bars。",
		},
		"transition.exit_steps": {
			En: "Number of rounds a deselected asset takes to reach zero (integer > 0, required) in linear-exit mode, shrinking by 1/steps of the anchor each round; other modes reject it.",
			Zh: "linear-exit 模式下被淘汰标的降到 0 所需的轮数（整数 > 0，必填），每轮缩减锚定仓位的 1/steps；其它模式不允许设置。",
		},
		"transition.basis": {
			En: "What the exit schedule scales (required for linear-exit and geometric): quantity scales the held units from the exit anchor; weight scales the NAV-fraction weight. Not allowed in other modes.",
			Zh: "退出节奏缩放的对象（linear-exit、geometric 必填）：quantity 按退出锚点的持仓数量缩放；weight 按净值权重缩放。其它模式不允许设置。",
		},
		"transition.period_bars": {
			En: "Cohort lifetime in decision bars, required in cohort mode and an integer multiple of rebalance.every_bars; the book is split into period_bars/every_bars batches (at most 1024).",
			Zh: "cohort 模式下每批的存活时长，决策 K 线数，必填且须为 rebalance.every_bars 的整数倍；仓位被拆成 period_bars/every_bars 批（最多 1024）。",
		},
		"transition.startup": {
			En: "Cohort start: gradual (default) opens one batch per rebalance until the book is full; seed-all opens all batches at once from the current ranking, staggering their expiry. Cohort mode only.",
			Zh: "cohort 启动方式：gradual（默认）每次调仓开一批直到建满；seed-all 首次按当前排名一次开满所有批次并错开到期。仅 cohort 模式可用。",
		},
		"transition.sizing": {
			En: "Cohort sizing: entry-nav (default) fixes each batch's quantity from the NAV at entry; current-nav resizes live batches to their weight times the current NAV on each valid rebalance. Cohort mode only.",
			Zh: "cohort 仓位口径：entry-nav（默认）按入场时净值固定各批数量；current-nav 在每次有效调仓时按当前净值重新计算各批数量。仅 cohort 模式可用。",
		},
		"transition.on_reselect": {
			En: "What happens when an asset that is exiting is selected again (exit modes only, default restore): restore cancels the exit; resume pauses the exit at the current size; finish and new-cohort keep exiting it and ignore the reselection this round.",
			Zh: "正在退出的标的被重新选中时的处理（仅退出类模式，默认 restore）：restore 取消退出；resume 在当前仓位暂停退出；finish、new-cohort 继续完成退出并忽略本轮重选。",
		},
		"transition.ratio": {
			En: "Geometric mode only (required, in (0,1)): the asset keeps ratio^step of its anchor each round, e.g. 0.5 halves it every round.",
			Zh: "仅 geometric 模式（必填，范围 (0,1)）：每轮保留锚定仓位的 ratio^step，例如 0.5 表示每轮减半。",
		},
		"transition.final_threshold": {
			En: "Geometric mode only (required, in (0,1)): once the remaining fraction of the anchor falls to this value or below, the position is closed completely.",
			Zh: "仅 geometric 模式（必填，范围 (0,1)）：剩余比例降到该值及以下时一次性清仓。",
		},
		"transition.alpha": {
			En: "Target-step mode only (required, in (0,1]): each rebalance moves a weight this fraction of the way from its previous value to the target; 1 equals direct.",
			Zh: "仅 target-step 模式（必填，范围 (0,1]）：每次调仓把权重从上次值向目标移动的比例；1 等同于 direct。",
		},
		"transition.entry_window_bars": {
			En: "Cohort mode only: bars after a batch is created during which its entry may keep filling toward the planned quantity (default every_bars); afterwards the batch holds what filled.",
			Zh: "仅 cohort 模式：每批创建后允许继续向计划数量建仓的 K 线数（默认 every_bars）；之后只保留已成交部分。",
		},
		"transition.by_asset": {
			En: "Per-asset overrides of exit_steps (linear-exit) or ratio (geometric), keyed by asset name; not allowed in other modes.",
			Zh: "按标的名称覆盖 exit_steps（linear-exit）或 ratio（geometric）的映射；其它模式不允许设置。",
		},

		// transition_asset: entries of transition.by_asset
		"transition_asset.exit_steps": {
			En: "Per-asset exit_steps for linear-exit mode (integer > 0 overrides the base; 0 keeps it); invalid in other modes.",
			Zh: "linear-exit 模式下该标的的退出轮数（整数 > 0 覆盖基础值，0 沿用基础值）；其它模式无效。",
		},
		"transition_asset.ratio": {
			En: "Per-asset ratio for geometric mode, in (0,1) (0 keeps the base value); invalid in other modes.",
			Zh: "geometric 模式下该标的的衰减比例，范围 (0,1)（0 沿用基础值）；其它模式无效。",
		},

		// allocation
		"allocation.method": {
			En: "How a side budget is split among chosen assets (default equal): equal; score weights by |score|; fixed-notional gives each asset fixed_notional capped by an equal split; inverse-volatility weights by 1/volatility; vol-target caps each asset's risk contribution at vol_target; erc (alias risk-parity), hrp, min-variance, mean-variance use the covariance of recent returns.",
			Zh: "每侧预算在入选标的间的分配方式（默认 equal）：equal 等权；score 按分数绝对值加权；fixed-notional 每个标的固定 fixed_notional（不超过等分额）；inverse-volatility 按 1/波动率加权；vol-target 把每个标的风险贡献封顶在 vol_target；erc（别名 risk-parity）、hrp、min-variance、mean-variance 基于近期收益协方差。",
		},
		"allocation.volatility_column": {
			En: "Name of the factor output column holding per-asset volatility for inverse-volatility/vol-target (default volatility); must be positive and finite to be used.",
			Zh: "inverse-volatility、vol-target 使用的因子输出列名，存放各标的波动率（默认 volatility）；仅正的有限值有效。",
		},
		"allocation.beta_column": {
			En: "Name of the factor output column holding per-asset beta used by beta_cap (default beta); required to be finite for held assets when beta_cap is set.",
			Zh: "beta_cap 使用的因子输出列名，存放各标的 beta（默认 beta）；设置 beta_cap 时持仓标的必须有有限的 beta。",
		},
		"allocation.risk_window": {
			En: "Number of decision-bar return observations used to estimate the covariance for erc/hrp/min-variance/mean-variance (default 20, integer 2..10000); with fewer observations the method falls back to inverse-volatility or equal weights.",
			Zh: "erc/hrp/min-variance/mean-variance 估计协方差所用的决策 K 线收益观测数（默认 20，整数 2..10000）；观测不足时退化为按波动率倒数或等权。",
		},
		"allocation.shrinkage": {
			En: "Covariance shrinkage intensity in [0,1] (default 0): 0 uses the sample covariance, larger values shrink off-diagonal terms toward zero.",
			Zh: "协方差收缩强度，范围 [0,1]（默认 0）：0 用样本协方差，越大则把非对角项向 0 收缩得越多。",
		},
		"allocation.risk_aversion": {
			En: "Risk-aversion coefficient of mean-variance (> 0, default 1); only allowed with method mean-variance.",
			Zh: "mean-variance 的风险厌恶系数（> 0，默认 1）；仅 method 为 mean-variance 时允许设置。",
		},
		"allocation.reserve_ratio": {
			En: "Share of every side budget kept in cash, in [0,1) (default 0): the effective budget is long/short_notional * (1 - reserve_ratio).",
			Zh: "每侧预算中保留为现金的比例，范围 [0,1)（默认 0）：实际预算为 long/short_notional * (1 - reserve_ratio)。",
		},
		"allocation.fixed_notional": {
			En: "Per-asset notional in the strategy budget currency, required (> 0) and only allowed with method fixed-notional; the weight is fixed_notional / NAV, capped by the equal split of the side budget.",
			Zh: "每个标的的名义金额，策略预算币种，method 为 fixed-notional 时必填（> 0），其它方法不允许；权重为 fixed_notional / 净值，并不超过该侧预算的等分额。",
		},
		"allocation.vol_target": {
			En: "Risk target required (> 0) and only allowed with method vol-target, in the same unit as the volatility column: each asset's weight is capped at vol_target / (volatility * number of assets).",
			Zh: "风险目标，method 为 vol-target 时必填（> 0），其它方法不允许，单位与波动率列一致：每个标的权重不超过 vol_target / (波动率 * 标的数)。",
		},
		"allocation.asset_cap": {
			En: "Maximum absolute weight of one asset as a NAV fraction (0 = off); enforced when sizing and again as a portfolio constraint by scaling the asset down.",
			Zh: "单个标的的最大绝对权重，占净值比例（0 表示不限）；分配时截断，并作为组合约束再次按比例缩减。",
		},
		"allocation.group_caps": {
			En: "Map from group name to the maximum total absolute weight (NAV fraction) of that group; every held asset must have a visible group, and over-limit groups are scaled down.",
			Zh: "分组名到该组绝对权重上限（占净值比例）的映射；每个持仓标的必须有可见分组，超限的组整体按比例缩减。",
		},
		"allocation.turnover_limit": {
			En: "Maximum one-way turnover per rebalance as a NAV fraction (half of the L1 weight change, 0 = off); ordinary moves are interpolated toward the previous weights, forced exits are exempt and risk caps still win.",
			Zh: "单次调仓的最大单边换手，占净值比例（权重变化 L1 的一半，0 表示不限）；普通调整向上次权重插值，强制退出不受限，风险上限仍然优先。",
		},
		"allocation.drift_threshold": {
			En: "Drift buffer in [0,1) as a NAV fraction: held positions within this distance of the target keep their exact quantity. 0 = off; takes precedence over rebalance.drift_threshold and must equal it when both are set.",
			Zh: "漂移缓冲，范围 [0,1)，按净值比例：与目标差距小于该值的持仓保持原数量。0 表示关闭；优先于 rebalance.drift_threshold，二者同时设置时必须相等。",
		},
		"allocation.net_cap": {
			En: "Maximum absolute net exposure (long minus short weights) as a NAV fraction, 0 = off; all weights are scaled down proportionally when exceeded.",
			Zh: "净敞口（多头权重减空头权重）绝对值上限，占净值比例，0 表示不限；超限时所有权重按比例缩减。",
		},
		"allocation.beta_cap": {
			En: "Maximum absolute portfolio beta (sum of weight * beta, 0 = off); needs a finite beta for every held asset and scales all weights down proportionally when exceeded.",
			Zh: "组合 beta（权重 * beta 之和）绝对值上限，0 表示不限；要求每个持仓标的有有限的 beta，超限时所有权重按比例缩减。",
		},
	}
}
