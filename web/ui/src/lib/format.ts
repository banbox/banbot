/**
 * 页面共用的数字格式化。统一约定：
 * - 空值、非数值、NaN、±Infinity 一律返回 fallback（默认 '-'），不会输出 "NaN"/"Infinity"；
 * - 千分位用英文逗号，小数点用 '.'，不依赖运行环境的 locale；
 * - 不使用科学计数法（超大值按整数写出）。
 * 时间戳格式化见 dateutil.ts 的 fmtTime（0 与非法值同样返回 '-'）。
 * 通过 $lib/common 也可导入这里的全部导出。
 */

/** 将 unknown 转成有限数字；无法转换返回 null。空串与 null/undefined 视为缺失。 */
export function toFinite(value: unknown): number | null {
	if (value === null || value === undefined || value === '') return null;
	const num = typeof value === 'number' ? value : Number(value);
	return Number.isFinite(num) ? num : null;
}

export interface FmtNumOptions {
	/** 最多保留的小数位，默认 2 */
	digits?: number;
	/** 最少保留的小数位（补零），默认 0；设为与 digits 相同即固定小数位 */
	minDigits?: number;
	/** 紧凑写法：1.2K / 3.4M / 5.6B / 7.8T */
	compact?: boolean;
	/** 正数前加 '+' */
	sign?: boolean;
	/** 缺失或非有限值时的占位，默认 '-' */
	fallback?: string;
	/** 是否千分位分组，默认 true */
	grouping?: boolean;
}

function group(integer: string): string {
	return integer.replace(/\B(?=(\d{3})+(?!\d))/g, ',');
}

function fixed(abs: number, max: number, min: number, grouping: boolean): string {
	const text = abs >= 1e21 ? BigInt(Math.trunc(abs)).toString() : abs.toFixed(max);
	const [integer, rawFraction = ''] = text.split('.');
	const fraction = rawFraction.replace(/0+$/, '').padEnd(min, '0');
	return (grouping ? group(integer) : integer) + (fraction ? `.${fraction}` : '');
}

/** 通用数字：千分位 + 最多 digits 位小数（去尾零）。fmtNum(1234.5) -> "1,234.5"，fmtNum(NaN) -> "-" */
export function fmtNum(value: unknown, opts: FmtNumOptions = {}): string {
	const { digits = 2, minDigits = 0, compact = false, sign = false, fallback = '-' } = opts;
	const grouping = opts.grouping ?? true;
	const num = toFinite(value);
	if (num === null) return fallback;
	const max = Math.max(0, Math.min(20, digits));
	const min = Math.max(0, Math.min(max, minDigits));
	let abs = Math.abs(num);
	let suffix = '';
	if (compact && abs >= 1000) {
		const units = ['K', 'M', 'B', 'T'];
		let idx = -1;
		while (abs >= 1000 && idx < units.length - 1) {
			abs /= 1000;
			idx++;
		}
		suffix = units[idx];
	}
	const body = fixed(abs, max, min, grouping);
	// 四舍五入后为 0 的负数不带负号
	const isZero = !/[1-9]/.test(body);
	const prefix = num < 0 && !isZero ? '-' : sign && num > 0 && !isZero ? '+' : '';
	return prefix + body + suffix;
}

export interface FmtPctOptions {
	/** 正数前加 '+' */
	sign?: boolean;
	/** 输入已经是百分数（12.3 表示 12.3%），默认按比例（0.123 表示 12.3%） */
	percent?: boolean;
	fallback?: string;
	/** 固定小数位（补零），默认只去尾零 */
	fixed?: boolean;
}

/** 百分比：fmtPct(0.12345) -> "12.35%"，fmtPct(12.3, 1, { percent: true }) -> "12.3%" */
export function fmtPct(value: unknown, digits = 2, opts: FmtPctOptions = {}): string {
	const num = toFinite(value);
	if (num === null) return opts.fallback ?? '-';
	const pct = opts.percent ? num : num * 100;
	const text = fmtNum(pct, {
		digits,
		minDigits: opts.fixed ? digits : 0,
		sign: opts.sign,
		fallback: opts.fallback
	});
	return text === (opts.fallback ?? '-') ? text : `${text}%`;
}

export interface FmtMoneyOptions extends Omit<FmtNumOptions, 'minDigits'> {
	/** 币种/单位文案，写在数字后面，例如 'USDT' */
	unit?: string;
	/** 固定小数位（补零），默认 true（金额列对齐） */
	fixed?: boolean;
}

/** 金额：默认固定 2 位小数、千分位。fmtMoney(1234.5, { unit: 'USDT' }) -> "1,234.50 USDT" */
export function fmtMoney(value: unknown, opts: FmtMoneyOptions = {}): string {
	const { unit, fixed: fixedDigits = true, ...rest } = opts;
	const digits = rest.digits ?? 2;
	const text = fmtNum(value, { ...rest, digits, minDigits: fixedDigits ? digits : 0 });
	if (text === (rest.fallback ?? '-')) return text;
	return unit ? `${text} ${unit}` : text;
}

const CENT_CURRENCIES = new Set([
	'USD',
	'USDT',
	'USDC',
	'FDUSD',
	'TUSD',
	'BUSD',
	'DAI',
	'USDE',
	'PYUSD',
	'CNY',
	'CNH',
	'HKD',
	'JPY',
	'KRW',
	'EUR',
	'GBP',
	'CHF',
	'CAD',
	'AUD',
	'SGD',
	'INR',
	'BRL',
	'TRY'
]);

/** 某结算币金额的小数位：法币与稳定币 2 位，币本位等其它币种 8 位；币种未知时按 2 位。 */
export function moneyDigits(currency: unknown): number {
	if (typeof currency !== 'string' || currency === '') return 2;
	return CENT_CURRENCIES.has(currency.toUpperCase()) ? 2 : 8;
}

/** 盈亏：返回文本与涨跌色类（up / down / ''），只用于会涨跌的数值 */
export function fmtPnl(value: unknown, digits = 2): { text: string; cls: string } {
	const num = toFinite(value);
	if (num === null) return { text: '-', cls: '' };
	const text = fmtNum(num, { digits, minDigits: digits, sign: true });
	return {
		text,
		cls: num > 0 && /[1-9]/.test(text) ? 'up' : num < 0 && /[1-9]/.test(text) ? 'down' : ''
	};
}

/**
 * 订单的 max_draw_down：默认口径是结算货币金额（≤0），bt_compat 旧口径是相对最大浮盈的回撤比例（≥0）。
 * 按符号区分，金额不能按百分比显示。
 */
export function fmtOrderDrawdown(value: unknown, digits = 2): string {
	const num = toFinite(value);
	if (num !== null && num < 0) return fmtNum(num, { digits });
	return fmtPct(value, digits);
}
