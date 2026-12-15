// 此文件仅用作简单在线策略编写过程中可能用到的自动补全。用不到的不要维护在这里，危险方法也禁用。

import { m } from '$lib/paraglide/messages.js';
import { sdkSymbols } from './sdk_symbols.gen';

// 定义自动提示项的类型
type CompletionItemType = 'struct' | 'variable' | 'function' | 'method';

// 定义自动提示项
interface CompletionItem {
	label: string; // 显示名称
	type: CompletionItemType; // 类型（结构体、变量、函数或方法）
	detail?: string; // 详细描述
	info?: string; // 更多信息（如参数、返回值等）
}

// 为每个Go包定义自动提示数据
interface PackageCompletions {
	[packageName: string]: CompletionItem[];
}

const taCompletions: CompletionItem[] = [
	{
		label: 'Series',
		type: 'struct',
		detail: m.completion_series()
	},
	{
		label: 'Cross',
		type: 'function',
		detail: '(se *Series, obj2 interface{}) int',
		info: m.completion_cross()
	},
	{ label: 'AvgPrice', type: 'function', detail: '(e *BarEnv) *Series', info: m.ta_avg_price() },
	{ label: 'HL2', type: 'function', detail: '(h, l *Series) *Series', info: m.ta_hl2() },
	{ label: 'HLC3', type: 'function', detail: '(h, l, c *Series) *Series', info: m.ta_hlc3() },
	{ label: 'Sum', type: 'function', detail: '(obj *Series, period int) *Series', info: m.ta_sum() },
	{ label: 'SMA', type: 'function', detail: '(obj *Series, period int) *Series', info: m.ta_sma() },
	{
		label: 'VWMA',
		type: 'function',
		detail: '(price *Series, vol *Series, period int) *Series',
		info: m.ta_vwma()
	},
	{ label: 'EMA', type: 'function', detail: '(obj *Series, period int) *Series', info: m.ta_ema() },
	{
		label: 'EMABy',
		type: 'function',
		detail: '(obj *Series, period int, initType int) *Series',
		info: m.ta_ema_by()
	},
	{ label: 'RMA', type: 'function', detail: '(obj *Series, period int) *Series', info: m.ta_rma() },
	{
		label: 'RMABy',
		type: 'function',
		detail: '(obj *Series, period int, initType int, initVal float64) *Series',
		info: m.ta_rma_by()
	},
	{ label: 'WMA', type: 'function', detail: '(obj *Series, period int) *Series', info: m.ta_wma() },
	{ label: 'HMA', type: 'function', detail: '(obj *Series, period int) *Series', info: m.ta_hma() },
	{
		label: 'TR',
		type: 'function',
		detail: '(high *Series, low *Series, close *Series) *Series',
		info: m.ta_tr()
	},
	{
		label: 'ATR',
		type: 'function',
		detail: '(high *Series, low *Series, close *Series, period int) *Series',
		info: m.ta_atr()
	},
	{
		label: 'MACD',
		type: 'function',
		detail: '(obj *Series, fast int, slow int, smooth int) (*Series, *Series)',
		info: m.ta_macd()
	},
	{
		label: 'MACDBy',
		type: 'function',
		detail: '(obj *Series, fast int, slow int, smooth int, initType int) (*Series, *Series)',
		info: m.ta_macd_by()
	},
	{ label: 'RSI', type: 'function', detail: '(obj *Series, period int) *Series', info: m.ta_rsi() },
	{
		label: 'RSI50',
		type: 'function',
		detail: '(obj *Series, period int) *Series',
		info: m.ta_rsi50()
	},
	{
		label: 'CRSI',
		type: 'function',
		detail: '(obj *Series, period, upDn, roc int) *Series',
		info: m.ta_crsi()
	},
	{
		label: 'CRSIBy',
		type: 'function',
		detail: '(obj *Series, period, upDn, roc, vtype int) *Series',
		info: m.ta_crsi_by()
	},
	{
		label: 'UpDown',
		type: 'function',
		detail: '(obj *Series, vtype int) *Series',
		info: m.ta_updown()
	},
	{
		label: 'PercentRank',
		type: 'function',
		detail: '(obj *Series, period int) *Series',
		info: m.ta_percent_rank()
	},
	{
		label: 'Highest',
		type: 'function',
		detail: '(obj *Series, period int) *Series',
		info: m.ta_highest()
	},
	{
		label: 'HighestBar',
		type: 'function',
		detail: '(obj *Series, period int) *Series',
		info: m.ta_highest_bar()
	},
	{
		label: 'Lowest',
		type: 'function',
		detail: '(obj *Series, period int) *Series',
		info: m.ta_lowest()
	},
	{
		label: 'LowestBar',
		type: 'function',
		detail: '(obj *Series, period int) *Series',
		info: m.ta_lowest_bar()
	},
	{
		label: 'KDJ',
		type: 'function',
		detail:
			'(high *Series, low *Series, close *Series, period int, sm1 int, sm2 int) (*Series, *Series, *Series)',
		info: m.ta_kdj()
	},
	{
		label: 'KDJBy',
		type: 'function',
		detail:
			'(high *Series, low *Series, close *Series, period int, sm1 int, sm2 int, maBy string) (*Series, *Series, *Series)',
		info: m.ta_kdj_by()
	},
	{
		label: 'Stoch',
		type: 'function',
		detail: '(high, low, close *Series, period int) *Series',
		info: m.ta_stoch()
	},
	{
		label: 'Aroon',
		type: 'function',
		detail: '(high *Series, low *Series, period int) (*Series, *Series, *Series)',
		info: m.ta_aroon()
	},
	{
		label: 'StdDev',
		type: 'function',
		detail: '(obj *Series, period int) (*Series, *Series)',
		info: m.ta_stddev()
	},
	{
		label: 'StdDevBy',
		type: 'function',
		detail: '(obj *Series, period int, ddof int) (*Series, *Series)',
		info: m.ta_stddev_by()
	},
	{
		label: 'BBANDS',
		type: 'function',
		detail: '(obj *Series, period int, stdUp, stdDn float64) (*Series, *Series, *Series)',
		info: m.ta_bbands()
	},
	{ label: 'TD', type: 'function', detail: '(obj *Series) *Series', info: m.ta_td() },
	{
		label: 'ADX',
		type: 'function',
		detail: '(high *Series, low *Series, close *Series, period int) *Series',
		info: m.ta_adx()
	},
	{
		label: 'ADXBy',
		type: 'function',
		detail: '(high *Series, low *Series, close *Series, period int, method int) *Series',
		info: m.ta_adx_by()
	},
	{
		label: 'PluMinDI',
		type: 'function',
		detail: '(high *Series, low *Series, close *Series, period int) (*Series, *Series)',
		info: m.ta_plu_min_di()
	},
	{
		label: 'PluMinDM',
		type: 'function',
		detail: '(high *Series, low *Series, close *Series, period int) (*Series, *Series)',
		info: m.ta_plu_min_dm()
	},
	{ label: 'ROC', type: 'function', detail: '(obj *Series, period int) *Series', info: m.ta_roc() },
	{
		label: 'HeikinAshi',
		type: 'function',
		detail: '(e *BarEnv) (*Series, *Series, *Series, *Series)',
		info: m.ta_heikin_ashi()
	},
	{ label: 'ER', type: 'function', detail: '(obj *Series, period int) *Series', info: m.ta_er() },
	{
		label: 'AvgDev',
		type: 'function',
		detail: '(obj *Series, period int) *Series',
		info: m.ta_avg_dev()
	},
	{ label: 'CCI', type: 'function', detail: '(obj *Series, period int) *Series', info: m.ta_cci() },
	{ label: 'CMF', type: 'function', detail: '(env *BarEnv, period int) *Series', info: m.ta_cmf() },
	{ label: 'ADL', type: 'function', detail: '(env *BarEnv) *Series', info: m.ta_adl() },
	{
		label: 'ChaikinOsc',
		type: 'function',
		detail: '(env *BarEnv, short int, long int) *Series',
		info: m.ta_chaikin_osc()
	},
	{
		label: 'KAMA',
		type: 'function',
		detail: '(obj *Series, period int) *Series',
		info: m.ta_kama()
	},
	{
		label: 'KAMABy',
		type: 'function',
		detail: '(obj *Series, period int, fast, slow int) *Series',
		info: m.ta_kama_by()
	},
	{
		label: 'WillR',
		type: 'function',
		detail: '(e *BarEnv, period int) *Series',
		info: m.ta_willr()
	},
	{
		label: 'StochRSI',
		type: 'function',
		detail: '(obj *Series, rsiLen int, stochLen int, maK int, maD int) (*Series, *Series)',
		info: m.ta_stoch_rsi()
	},
	{ label: 'MFI', type: 'function', detail: '(e *BarEnv, period int) *Series', info: m.ta_mfi() },
	{
		label: 'RMI',
		type: 'function',
		detail: '(obj *Series, period int, montLen int) *Series',
		info: m.ta_rmi()
	},
	{
		label: 'LinReg',
		type: 'function',
		detail: '(obj *Series, period int) *Series',
		info: m.ta_lin_reg()
	},
	{
		label: 'LinRegAdv',
		type: 'function',
		detail: '(obj *Series, period int, angle, intercept, degrees, r, slope, tsf bool) *Series',
		info: m.ta_lin_reg_adv()
	},
	{ label: 'CTI', type: 'function', detail: '(obj *Series, period int) *Series', info: m.ta_cti() },
	{ label: 'CMO', type: 'function', detail: '(obj *Series, period int) *Series', info: m.ta_cmo() },
	{
		label: 'CMOBy',
		type: 'function',
		detail: '(obj *Series, period int, maType int) *Series',
		info: m.ta_cmo_by()
	},
	{ label: 'CHOP', type: 'function', detail: '(e *BarEnv, period int) *Series', info: m.ta_chop() },
	{
		label: 'ALMA',
		type: 'function',
		detail: '(obj *Series, period int, sigma, distOff float64) *Series',
		info: m.ta_alma()
	},
	{
		label: 'Stiffness',
		type: 'function',
		detail: '(obj *Series, maLen, stiffLen, stiffMa int) *Series',
		info: m.ta_stiffness()
	},
	{
		label: 'DV2',
		type: 'function',
		detail: '(h, l, c *Series, period, maLen int) *Series',
		info: m.ta_dv()
	},
	{
		label: 'UTBot',
		type: 'function',
		detail: '(c, atr *Series, rate float64) *Series',
		info: m.ta_ut_bot()
	},
	{
		label: 'STC',
		type: 'function',
		detail: '(obj *Series, period, fast, slow int, alpha float64) *Series',
		info: m.ta_stc()
	}
];

// BanBot Go包的CodeMirror自动提示数据源
const banCompletions: PackageCompletions = {
	core: [
		{
			label: 'Param',
			type: 'struct',
			detail: m.param_struct(),
			info: `For defining and managing system parameters, especially for hyperparameter search scenarios.\nMain fields: Name(parameter name), VType(parameter value type), Min(minimum value), Max(maximum value), Mean(mean value), IsInt(is integer), Rate(normal distribution ratio)`
		},
		{
			label: 'SplitSymbol',
			type: 'function',
			detail: m.split_symbol_core(),
			info: `Parameters: pair string - trading pair name\nReturns: string - base currency\nstring - quote currency\nstring - base currency code\nstring - quote currency code`
		},
		{
			label: 'PNorm',
			type: 'function',
			detail: m.pnorm(),
			info: `Parameters: min float64 - minimum value\nmax float64 - maximum value\nReturns: *Param - parameter object`
		},
		{
			label: 'PNormF',
			type: 'function',
			detail: m.pnorm_f(),
			info: `Parameters: min float64 - minimum value\nmax float64 - maximum value\nmean float64 - mean value\nrate float64 - ratio\nReturns: *Param - parameter object`
		},
		{
			label: 'PUniform',
			type: 'function',
			detail: m.puniform(),
			info: `Parameters: min float64 - minimum value\nmax float64 - maximum value\nReturns: *Param - parameter object`
		},
		{
			label: 'IsLimitOrder',
			type: 'function',
			detail: m.is_limit_order(),
			info: `Parameters: t int - order type\nReturns: bool - whether it's a limit order`
		}
	],
	config: [
		{
			label: 'RunPolicyConfig',
			type: 'struct',
			detail: m.run_policy_config(),
			info: `Configuration structure for running multiple strategies simultaneously`
		}
	],
	strat: [
		{
			label: 'TradeStrat',
			type: 'struct',
			detail: m.strat_trade_strat(),
			info: `A strategy definition: a declarative Spec (Name, Version, WarmupNum, StakeRate, ...) plus the Handlers it runs (OnBar, OnData, ...). Shared by every job of the strategy: keep per-job state on the StratJob (More), never on the definition.`
		},
		{
			label: 'StratJob',
			type: 'struct',
			detail: m.strat_strat_job(),
			info: `One strategy running on one instrument and timeframe of an account. Strategy code reads Strat, Env, Ins, TimeFrame, Account and DataHub and keeps its own state in More; orders are placed with the option-style Enter/Exit methods.`
		},
		{
			label: 'BatchMap',
			type: 'struct',
			detail: m.strat_batch_map(),
			info: `Batch execution task pool for all symbols under current exchange-market-timeframe.\nMain fields: Map(task mapping), TFMSecs(timeframe milliseconds), ExecMS(batch task execution timestamp)`
		},
		{
			label: 'EnterReq',
			type: 'struct',
			detail: m.strat_enter_req(),
			info: `Main fields: Tag(entry signal), StratName(strategy name), Short(whether short), OrderType(order type), Limit(limit order entry price), CostRate(open position multiplier), LegalCost(fiat currency amount spent), Leverage(leverage multiplier), Amount(entry target amount), StopLossVal(distance from entry price to stop loss price), StopLoss(stop loss trigger price), StopLossLimit(stop loss limit price), StopLossRate(stop loss exit ratio), StopLossTag(stop loss reason), TakeProfitVal(distance from entry price to take profit price), TakeProfit(take profit trigger price), TakeProfitLimit(take profit limit price), TakeProfitRate(take profit exit ratio), TakeProfitTag(take profit reason), StopBars(entry limit order timeout candles)`
		},
		{
			label: 'ExitReq',
			type: 'struct',
			detail: m.strat_exit_req(),
			info: `Main fields: Tag(exit signal), StratName(strategy name), EnterTag(only exit orders with entry signal EnterTag), Dirt(direction), OrderType(order type), Limit(limit order exit price), ExitRate(exit ratio), Amount(target amount to exit), OrderID(only exit specified order), UnFillOnly(only exit unfilled part), FilledOnly(only exit filled orders), Force(whether force exit)`
		},
		{
			label: 'AddStratGroup',
			type: 'function',
			detail: m.strat_add_strat_group(),
			info: `Parameters: group string - strategy group name\nitems map[string]FuncMakeStrat - strategy creation function mapping`
		}
	],
	ta: taCompletions,
	banta: taCompletions
};

// 包补全项：稳定 SDK 符号集生成的全部符号（sdk_symbols.gen.ts），手写的说明按名字覆盖；ta/banta 为手写的指标表
function packageCompletions(packageName: string): CompletionItem[] | undefined {
	const curated = banCompletions[packageName];
	const generated = sdkSymbols[packageName];
	if (!generated) return curated;
	const described = new Map((curated ?? []).map((item) => [item.label, item]));
	return generated.map((symbol) => described.get(symbol.label) ?? symbol);
}

// 创建自动补全扩展
// eslint-disable-next-line @typescript-eslint/no-explicit-any -- untyped JSON / server payload boundary
export function createBanBotCompletionSource(context: any) {
	const packageMatch = context.matchBefore(/\w+\.(\w*)$/);
	if (packageMatch) {
		const packageName = packageMatch.text.split('.')[0];
		const items = packageCompletions(packageName);
		if (items) {
			const afterDot = (packageMatch.text.split('.')[1] || '').toLowerCase();
			return {
				from: packageMatch.from + packageName.length + 1,
				options: items
					.filter((item) => !afterDot || item.label.toLowerCase().startsWith(afterDot))
					.map((item) => ({
						label: item.label,
						type: item.type,
						detail: item.detail || '',
						info: item.info || '',
						boost: item.type === 'method' ? 2 : 1 // 方法优先显示
					}))
			};
		}
	}
	return null;
}
