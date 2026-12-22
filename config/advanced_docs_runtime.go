package config

// advDocsRuntime documents the data, execution, account and instrument sections.
func advDocsRuntime() map[string]advDoc {
	docs := map[string]advDoc{
		"data.namespace": {
			En: `Free-form label appended to the storage identity of the historical input (<identity>/namespace/<label>), so runs that share a database can keep separate input and cache identities.`,
			Zh: `自由标签，追加到历史输入的存储标识后（<标识>/namespace/<标签>），使共用同一数据库的多次运行拥有互不混淆的输入与缓存身份。`,
		},
		"data.page_rows": {
			En: `Rows per logical input page read from storage; defaults to 20000. Not applicable when data.archive drives the run.`,
			Zh: `从存储读取历史输入时每个逻辑页的行数，默认 20000；由 data.archive 驱动时不能设置。`,
		},
		"data.prefetch_rows": {
			En: `Total rows the background prefetcher may hold ahead of the replay. Omitted: half of max_records (the smallest across storage-driven factors), or page_rows times the stream count when that is 0.`,
			Zh: `后台预取最多可领先回放缓存的总行数。省略时取 max_records 的一半（多个存储驱动因子取最小值），结果为 0 时回退为 page_rows 乘以流数量。`,
		},
		"data.prefetch_concurrency": {
			En: `Maximum number of background page reads running at once across all streams; defaults to 4, must stay within 1..32.`,
			Zh: `所有数据流并发进行的后台分页读取上限，默认 4，取值须在 1 到 32 之间。`,
		},
		"data.page_bytes": {
			En: `Byte limit for one decoded input page (0 = no limit). It bounds logical page payload only, not process heap or RSS.`,
			Zh: `单个已解码输入页的字节上限（0 表示不限制）。它只约束逻辑页载荷，不等于进程堆内存或 RSS。`,
		},
		"data.archive": {
			En: `Path of a historical archive replayed instead of database storage; relative paths resolve against the file that declares it. Takes effect only when the strategy has no own chunks, and then only max_records, archive and pit_policy may remain in data.`,
			Zh: `改为回放历史归档文件而非数据库存储，相对路径以声明它的配置文件为基准。仅当策略自身没有 chunks 时生效，此时 data 下只能保留 max_records、archive、pit_policy。`,
		},
		"data.max_records": {
			En: `Maximum number of input records a factor replay may retain at once (positive integer); overrides the strategy default of 500000 and also bounds the default prefetch.`,
			Zh: `因子回放可同时保留的输入记录数上限（正整数），覆盖策略默认的 500000，同时影响默认预取行数。`,
		},
		"data.pit_policy": {
			En: `Point-in-time visibility policy of historical input. Database storage requires static-approximation (latest values, not revision-exact) and rejects strict; an archive accepts available-at or strict.`,
			Zh: `历史输入的时点可见性策略。数据库存储必须显式写 static-approximation（使用最新值，不保证修订精确）且拒绝 strict；归档输入接受 available-at 或 strict。`,
		},
	}
	shared := map[string]advDoc{
		"ts_facade": {
			En: `Removed key: the shared order facade no longer exists and the embedded time-series robot always uses the Hub order manager. Setting it is a config error; delete it.`,
			Zh: `已移除的键：共享订单门面已不存在，内嵌时序机器人固定使用 Hub 订单管理器。写入会直接报配置错误，请删除。`,
		},
		"mode": {
			En: `Replay mode of a factor backtest: events (default) replays order events through the ledger, weights evaluates target weights only; a mixed backtest with a time-series engine requires events. Other listed values are accepted by the schema but not read by the backtest.`,
			Zh: `因子回测的回放方式：events（默认）经账本回放订单事件，weights 只按目标权重评估；含时序引擎的混合回测必须用 events。枚举中的其他值可通过校验，但回测不读取。`,
		},
		"store": {
			En: `Path of the SQLite file holding the account ledger of an embedded account (relative to the declaring config file). Unset: <datadir>/execution/ledgers/<env>/<venue>-<type>/<account>/ledger.db; a Hub chooses its own store.`,
			Zh: `内嵌账户的账本 SQLite 文件路径（相对声明它的配置文件）。未设时为 <数据目录>/execution/ledgers/<env>/<场所>-<类型>/<账户>/ledger.db；Hub 自行选择账本位置。`,
		},
		"history": {
			En: `Output path for the cold history of a backtest ledger (relative to the declaring config file); only for backtest output, and two accounts may not share one path.`,
			Zh: `回测账本冷历史的输出路径（相对声明它的配置文件），仅用于回测输出；不同账户不能共用同一路径。`,
		},
		"sender_lease_dir": {
			En: `Directory of the sender lease that fences order submission across processes; must be the exact absolute directory any previous sender used. Unset: <datadir>/execution/sender-leases (leases are keyed by account inside it).`,
			Zh: `用于跨进程围栏下单的发送方租约目录，必须与此前发送方使用的绝对目录完全一致。未设时为 <数据目录>/execution/sender-leases（租约在目录内按账户区分）。`,
		},
		"hub_socket": {
			En: `Unix socket path of the execution Hub; defaults to <datadir>/execution/hub.sock. The parent directory must not be group or world writable, and the path is limited to about 104 bytes on macOS.`,
			Zh: `执行 Hub 的 Unix socket 路径，默认 <数据目录>/execution/hub.sock。父目录不得对组或其他用户可写，macOS 下路径约限 104 字节。`,
		},
		"live_provider": {
			En: `Where live orders are executed: empty, banexg or hub go through the Hub (fail-closed when the Hub is missing); a name registered via RegisterFactorLiveBinding selects the embedded execution path.`,
			Zh: `实盘订单的执行来源：留空、banexg 或 hub 都走 Hub（Hub 缺失时拒绝运行，不回退本地发送）；经 RegisterFactorLiveBinding 注册的自定义名称走内嵌执行路径。`,
		},
		"funding_policy": {
			En: `How perpetual funding is charged in simulation: explicit-zero charges none by choice, venue-rate settles the venue's published rate (dry_run time-series accounts), required-stream and storage take funding from a data stream for factor backtests. A dry_run Hub with the factor engine requires explicit-zero.`,
			Zh: `模拟中永续合约资金费的计法：explicit-zero 明确选择不计费，venue-rate 按交易所公布费率结算（dry_run 时序账户），required-stream 与 storage 在因子回测中从数据流取资金费。dry_run Hub 上的因子引擎必须写 explicit-zero。`,
		},
		"protection_mode": {
			En: `Where stop and protection orders live: software keeps them in local monitoring, native_preferred places venue-native conditional orders when the adapter declares support. Omitted: follows order_mode (local gives software, exchange_first gives native_preferred).`,
			Zh: `止损等保护单的存放位置：software 由本地监控，native_preferred 在适配器声明支持时下交易所原生条件单。省略时随 order_mode（local 对应 software，exchange_first 对应 native_preferred）。`,
		},
		"order_mode": {
			En: `Order placement policy: local keeps far-from-market limits and dormant special orders internal and only sends marketable remainders to the venue; exchange_first sends exclusive limit orders to the venue without the distance condition. Stops, trailing activation and expiry are never relaxed.`,
			Zh: `下单摆放策略：local 把远离市价的限价单和休眠的特殊单留在本地，只把可成交部分发往交易所；exchange_first 对独占的限价单取消距离条件直接挂到交易所。止损、追踪激活和到期从不放宽。`,
		},
		"near_limit_bps": {
			En: `Distance in basis points (0..10000) between a limit price and the market within which a limit order is placed on the venue under order_mode local; 0 or omitted means 10 bps. A relative distance, never permission to fill internally outside the limit.`,
			Zh: `local 模式下限价单离现价多近（基点，0 到 10000）才会挂到交易所，0 或省略取 10 基点。它只是相对距离，并不允许在限价之外内部成交。`,
		},
		"paper_fill_model": {
			En: `Fill assumption of simulated orders: midpoint (default when empty) fills at the mid price, bid-ask crosses the spread, mid-entry-market-exit assumes midpoint limit entries fill and exits cross as market orders. The embedded production time-series robot rejects it.`,
			Zh: `模拟订单的成交假设：midpoint（留空时的默认）按中间价成交，bid-ask 穿越买卖价差，mid-entry-market-exit 假设入场限价按中间价成交、离场按市价穿越。内嵌生产时序机器人不接受该键。`,
		},
		"instruments": {
			En: `Ledger instrument declarations of the account, keyed by positive SID (a number or numeric string); each value is a mapping with the instrument keys. Required for embedded and replay accounts that cannot derive units from market rules.`,
			Zh: `账户的账本品种声明，键为正整数 SID（数字或数字字符串），值为含品种字段的映射。无法从市场规则推导单位的内嵌与回放账户必须声明。`,
		},
		"margin_rate": {
			En: `Collateral rate applied to position notional by risk admission, a decimal fraction in (0, 1] (0.1 = 10%). Required for production and paper accounts; with leverage set, margin_rate must be at least 1/leverage.`,
			Zh: `风控准入对持仓名义金额计提的保证金率，取 (0, 1] 的小数比例（0.1 即 10%）。生产与纸面账户必填；设置了 leverage 时 margin_rate 不得低于 1/leverage。`,
		},
		"max_account_margin": {
			En: `Absolute cap on total account margin, in the settlement currency (decimal). An order that raises margin is rejected once it would exceed this cap or the account equity; reducing orders are not blocked.`,
			Zh: `账户总保证金的绝对上限，单位为结算币种（十进制数）。增加保证金的订单一旦超过该上限或账户权益就会被拒绝，减仓不受限。`,
		},
		"max_virtual_gross": {
			En: `Absolute cap on the summed gross notional of all strategies' virtual positions, in the settlement currency (decimal). Orders that raise total gross above it are rejected; reducing orders are not blocked.`,
			Zh: `所有策略虚拟持仓名义总额（gross）的绝对上限，单位为结算币种（十进制数）。使总额超过该值的订单会被拒绝，减仓不受限。`,
		},
		"strategy_gross_limit": {
			En: `Per-strategy gross notional limit in the settlement currency (decimal), also used as the strategy's maximum notional. Omitted or zero in a storage backtest: initial NAV times leverage.`,
			Zh: `单个策略的名义总额上限，单位为结算币种（十进制数），同时作为该策略的最大名义金额。存储回测中省略或为 0 时取初始净值乘以杠杆。`,
		},
	}
	for key, doc := range shared {
		docs["execution."+key] = doc
		docs["account."+key] = doc
	}
	docs["execution.accounts"] = advDoc{
		En: `Legacy per-account overrides, keyed by account name: each value may set the same execution keys and wins over the global execution value; the root accounts section is the preferred place, and writing the same field in both is a conflict.`,
		Zh: `按账户名组织的旧式账户级覆盖：每个账户可写同一组执行键并覆盖全局 execution 的值；推荐改用根级 accounts，同一字段两处都写会报冲突。`,
	}
	for key, doc := range map[string]advDoc{
		"id": {
			En: `Canonical instrument identity (nonempty, no surrounding spaces) used by lots, orders and plans; must be unique among the account's instruments and must not equal an option's underlying.`,
			Zh: `品种的规范标识（非空、首尾无空白），账本的批次、订单和计划都用它引用；在账户内必须唯一，且不得等于期权的标的标识。`,
		},
		"version": {
			En: `Canonical version label of the descriptor (nonempty, no surrounding spaces); a change of rules is a new version, and stored lots keep the version they were opened with.`,
			Zh: `品种描述的规范版本号（非空、首尾无空白）。规则变化即为新版本，已持久化的批次保留开仓时的版本。`,
		},
		"valuation": {
			En: `Valuation model: linear_perpetual and linear_future settle price difference times contract size, inverse_perpetual and inverse_future settle in the base currency (1/entry - 1/exit), spot exchanges full value for cash, cash_european_option pays an option payoff at expiry (needs option).`,
			Zh: `估值模型：linear_perpetual、linear_future 按价差乘合约乘数结算盈亏；inverse_perpetual、inverse_future 以基础币种结算（1/开仓价 - 1/平仓价）；spot 以全额现金换入换出；cash_european_option 到期按期权收益结算（需配 option）。`,
		},
		"option": {
			En: `Option terms (underlying id, call or put, strike, expiry, stress bound, exercise style, delivery); required for valuation cash_european_option and rejected for any other valuation.`,
			Zh: `期权条款（标的标识、call 或 put、行权价、到期时间、压力上限、行权方式、交割方式）。valuation 为 cash_european_option 时必填，其他估值模型下会被拒绝。`,
		},
		"bond": {
			En: `Bond terms (face value, annual coupon rate, coupon frequency, issue and maturity time, day count, quantity unit, quote mode); only valid with valuation spot.`,
			Zh: `债券条款（面值、年票息率、付息频率、发行与到期时间、计息规则、数量单位、报价方式），只能与 spot 估值一起使用。`,
		},
		"settlement_currency": {
			En: `Currency in which this instrument's profit, fees and margin are settled (nonempty, no surrounding spaces).`,
			Zh: `该品种的盈亏、手续费和保证金的结算币种（非空、首尾无空白）。`,
		},
		"quantity_step": {
			En: `Smallest tradable quantity increment (positive decimal); the ledger counts quantity in whole steps, so notional = steps x quantity_step x contract_size x price.`,
			Zh: `最小可交易数量步长（正十进制数）。账本按整数步长记数量，名义金额 = 步数 × quantity_step × contract_size × 价格。`,
		},
		"contract_size": {
			En: `Value of one ledger quantity unit (positive decimal), the multiplier in notional and profit calculation. Crypto spot and linear contracts count base units, so it is 1 (not the venue's contract size, also on OKX, Gate and the like); inverse contracts take the quote-currency face value per contract; lot-quoted futures and CFDs the underlying units per lot.`,
			Zh: `账本一个数量单位的价值（正十进制数），是名义金额和盈亏计算中的乘数。加密货币现货与线性合约的数量是基础币，填 1（不是场所的张面值，OKX、Gate 等也一样）；反向合约填每张的计价币面值；期货、CFD 等按手计价的品种填每手对应的标的数量。`,
		},
		"price_tick": {
			En: `Minimum price increment (positive decimal) the instrument's prices are quoted in.`,
			Zh: `品种报价的最小价格变动单位（正十进制数）。`,
		},
		"money_scale": {
			En: `Decimal places (0..18) that money amounts are rounded to; it matters where results are not finite decimals, such as inverse contract notional (rounded half-up).`,
			Zh: `金额取整的小数位数（0 到 18），用于结果不是有限小数的场景，例如反向合约名义金额（四舍五入）。`,
		},
		"min_steps": {
			En: `Minimum order size in quantity steps (nonnegative integer); smaller orders are rejected. Ignored when dated rule versions are attached, then the rule set of that time applies.`,
			Zh: `最小下单量，以数量步长数计（非负整数），小于它的订单会被拒绝。绑定了带日期的规则版本时不再使用，改按当时的规则集。`,
		},
		"min_notional": {
			En: `Minimum order notional in the settlement currency (nonnegative decimal); smaller orders are rejected as below minimum notional. Ignored when a rule set is attached.`,
			Zh: `最小下单名义金额，单位为结算币种（非负十进制数），低于它的订单按低于最小名义金额拒绝。已绑定规则集时不再使用。`,
		},
		"expiry_ms": {
			En: `Last trading time of a dated contract as a Unix timestamp in milliseconds; 0 or omitted means no expiry or unknown.`,
			Zh: `有到期日合约的最后交易时间，Unix 毫秒时间戳；0 或省略表示无到期日或未知。`,
		},
		"calendar": {
			En: `Name of the trading calendar whose day rolls age this instrument's positions (today to yesterday) and release sell locks and unsettled cash; empty uses the account's default calendar.`,
			Zh: `交易日历名称：该日历的日切会老化此品种持仓（今仓转昨仓）并释放卖出锁定与未交收现金；留空使用账户默认日历。`,
		},
	} {
		docs["instrument."+key] = doc
	}
	return docs
}
