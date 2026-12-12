import type { EquityPoint } from '$lib/ui/PnlCurve.svelte';

export type PnlRange = '7' | '30' | '90' | 'all';
export type EquityKind = 'bot' | 'exchange';
export type Availability = Partial<Record<EquityKind, boolean>>;

export interface EquityCurve {
	currency: string;
	available: Availability;
	points: EquityPoint[];
}

export interface CurvePrefs {
	kind: EquityKind;
	range: PnlRange;
}

const DAY_MS = 86_400_000;
const RANGES: PnlRange[] = ['7', '30', '90', 'all'];

/** 区间起点（毫秒）；all 返回 0，表示不限 */
export function pnlRangeStart(range: PnlRange, now: number): number {
	return range === 'all' ? 0 : now - Number(range) * DAY_MS;
}

/** 数据源与区间在 localStorage 中的键，按机器人账户区分 */
export function curvePrefsKey(accountId: string): string {
	return `banbot-dash-curve:${accountId}`;
}

/** 解析已保存的选择；非法或缺失的字段回到默认（bot，30 天） */
export function parseCurvePrefs(raw: string | null | undefined): CurvePrefs {
	let data: { kind?: unknown; range?: unknown } = {};
	try {
		data = JSON.parse(raw ?? '') ?? {};
	} catch {
		/* 使用默认值 */
	}
	return {
		kind: data.kind === 'exchange' ? 'exchange' : 'bot',
		range: RANGES.includes(data.range as PnlRange) ? (data.range as PnlRange) : '30'
	};
}

/** 把 /equity_curve 的响应整理成按时间升序的点；字段缺失的点丢弃，pnl 与 open 仅 bot 有 */
export interface EquityCurveResponse {
	[key: string]: unknown;
	currency?: unknown;
	available?: Availability | null;
	points?: unknown;
}

interface RawEquityPoint {
	t?: unknown;
	v?: unknown;
	pnl?: unknown;
	open?: unknown;
}

export function buildEquityCurve(response: EquityCurveResponse | undefined | null): EquityCurve {
	const points: EquityPoint[] = [];
	const items: Array<RawEquityPoint | null> = Array.isArray(response?.points)
		? response.points
		: [];
	for (const item of items) {
		if (!item) continue;
		const t = Number(item?.t),
			v = Number(item?.v);
		if (!Number.isFinite(t) || !Number.isFinite(v) || item?.v === null) continue;
		const point: EquityPoint = { t, v };
		if (Number.isFinite(Number(item.pnl)) && item.pnl !== null) point.pnl = Number(item.pnl);
		if (Number.isFinite(Number(item.open)) && item.open !== null) point.open = Number(item.open);
		points.push(point);
	}
	points.sort((a, b) => a.t - b.t);
	return {
		currency: typeof response?.currency === 'string' ? response.currency : '',
		available: { bot: response?.available?.bot, exchange: response?.available?.exchange },
		points
	};
}

/** 当前选择不可用（明确为 false）时退回另一个；两者都不可用时保持原选择。未知视为可用 */
export function resolveKind(preferred: EquityKind, available: Availability): EquityKind {
	if (available[preferred] !== false) return preferred;
	const other: EquityKind = preferred === 'bot' ? 'exchange' : 'bot';
	return available[other] !== false ? other : preferred;
}

export interface EquityChange {
	delta: number;
	/** 相对起点的比例（0.0123 即 1.23%）；起点为 0 时为 null */
	ratio: number | null;
	trend: 'up' | 'down' | 'flat';
}

/** 相对区间起点的变动 */
export function equityChange(start: number, current: number): EquityChange {
	const delta = current - start;
	return {
		delta,
		ratio: start === 0 ? null : delta / Math.abs(start),
		trend: delta > 0 ? 'up' : delta < 0 ? 'down' : 'flat'
	};
}

/** 横轴标签粒度：跨度不超过 2 天显示到分钟，否则只显示日期 */
export function axisTemplate(spanMs: number): string {
	return spanMs <= 2 * DAY_MS ? 'MM-DD HH:mm' : 'YYYY-MM-DD';
}

export interface EquityScale {
	min: number;
	max: number;
	ticks: number[];
	/** 刻度标签需要的小数位 */
	decimals: number;
}

/** y 轴范围：自适应数据并留边距，不强制包含 0，刻度取整齐的步长 */
export function equityScale(values: number[]): EquityScale {
	const finite = values.filter(Number.isFinite);
	if (!finite.length) return { min: 0, max: 1, ticks: [0, 1], decimals: 0 };
	let lo = Math.min(...finite),
		hi = Math.max(...finite);
	if (hi === lo) {
		const pad = Math.abs(lo) * 0.005 || 1;
		lo -= pad;
		hi += pad;
	} else {
		const pad = (hi - lo) * 0.08;
		lo -= pad;
		hi += pad;
	}
	const rough = (hi - lo) / 4;
	const mag = Math.pow(10, Math.floor(Math.log10(rough)));
	const step = [1, 2, 2.5, 5, 10].map((s) => s * mag).find((s) => s >= rough) ?? 10 * mag;
	const min = Math.floor(lo / step) * step,
		max = Math.ceil(hi / step) * step;
	const ticks: number[] = [];
	for (let i = 0; min + i * step <= max + step / 2; i++)
		ticks.push(Number((min + i * step).toPrecision(12)));
	return {
		min,
		max,
		ticks,
		decimals: Math.min(8, Math.max(0, -Math.floor(Math.log10(step) + 1e-9)))
	};
}

/** 距离下一次允许刷新还需等待的毫秒数；0 表示可以立即请求 */
export function refreshWait(lastAt: number, now: number, minGap = 30_000): number {
	return lastAt > 0 ? Math.max(0, lastAt + minGap - now) : 0;
}
