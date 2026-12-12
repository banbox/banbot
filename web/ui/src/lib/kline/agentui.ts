// Pure helpers that map the assistant/script result protocol onto chart
// overlays and indicators. Display only: nothing here talks to the backend.
// klinecharts is imported for types only so these helpers run under node tests.
import type { KLineData } from 'klinecharts';

export const AGENT_GROUP = 'agent_ui';
export const AGENT_SERIES_INDICATOR = 'AgentSeriesValues';
export const MAX_AGENT_ITEMS = 500;

/** Drawing overlays an assistant may request. trade/ruler/barSignal are excluded on purpose. */
export const AGENT_OVERLAYS: ReadonlySet<string> = new Set([
	'arrow',
	'circle',
	'rect',
	'triangle',
	'parallelogram',
	'fibonacciCircle',
	'fibonacciSegment',
	'fibonacciSpiral',
	'fibonacciSpeedResistanceFan',
	'fibonacciExtension',
	'gannBox',
	'threeWaves',
	'fiveWaves',
	'eightWaves',
	'anyWaves',
	'abcd',
	'xabcd',
	'note',
	'priceLine',
	'priceChannelLine',
	'parallelStraightLine',
	'straightLine',
	'rayLine',
	'segment',
	'horizontalStraightLine',
	'horizontalRayLine',
	'horizontalSegment',
	'verticalStraightLine',
	'verticalRayLine',
	'verticalSegment'
]);

type Bar = Pick<KLineData, 'timestamp' | 'high' | 'low'>;
export type ChartColors = { long: string; short: string };
export type OverlaySpec = {
	name: string;
	points: { timestamp: number; value: number }[];
	extendData?: unknown;
	styles?: Record<string, unknown>;
	groupId: string;
	lock: boolean;
	visible: boolean;
};
export type SeriesSpec = { name: string; pane: 'main' | 'sub'; values: Record<number, number> };
export type Built<T> = { items: T[]; skipped: number };

const colorPattern = /^(#[0-9a-fA-F]{3,8}|rgba?\(\s*[\d.\s,%/]+\)|[a-zA-Z]{3,20})$/;
export function safeColor(value: unknown, fallback: string): string {
	return typeof value === 'string' && colorPattern.test(value.trim()) ? value.trim() : fallback;
}

export function finite(value: unknown): number | undefined {
	const n = typeof value === 'string' && value.trim() !== '' ? Number(value) : value;
	return typeof n === 'number' && Number.isFinite(n) ? n : undefined;
}

function pickTime(row: Record<string, unknown>, keys: string[]): number | undefined {
	for (const key of keys) {
		const n = finite(row[key]);
		if (n !== undefined) return n;
	}
	return undefined;
}

const timeKeys = ['time_ms', 'timestamp', 'ts', 'time'];

/** Index of the bar containing ts (last bar whose timestamp <= ts), or -1 when outside the data range. */
export function barIndex(bars: readonly Bar[], ts: number): number {
	if (!bars.length || ts < bars[0].timestamp) return -1;
	let lo = 0,
		hi = bars.length - 1;
	while (lo < hi) {
		const mid = (lo + hi + 1) >> 1;
		if (bars[mid].timestamp <= ts) lo = mid;
		else hi = mid - 1;
	}
	// A timestamp far past the last bar is not on this chart.
	const step =
		bars.length > 1 ? bars[bars.length - 1].timestamp - bars[bars.length - 2].timestamp : 0;
	if (lo === bars.length - 1 && step > 0 && ts >= bars[lo].timestamp + step) return -1;
	return lo;
}

function asRows(value: unknown): Record<string, unknown>[] {
	return Array.isArray(value)
		? value
				.slice(0, MAX_AGENT_ITEMS)
				.filter((v): v is Record<string, unknown> => !!v && typeof v === 'object')
		: [];
}

/** markers -> barSignal overlays. Note the established extendData spelling `postion`. */
export function buildMarkers(
	markers: unknown,
	bars: readonly Bar[],
	colors: ChartColors
): Built<OverlaySpec> {
	const items: OverlaySpec[] = [];
	const rows = asRows(markers);
	for (const row of rows) {
		const ts = pickTime(row, timeKeys);
		const i = ts === undefined ? -1 : barIndex(bars, ts);
		if (i < 0) continue;
		const side = String(row.side ?? '').toLowerCase();
		const position =
			row.position === 'top' || row.position === 'bottom'
				? row.position
				: side === 'short' || side === 'sell'
					? 'top'
					: 'bottom';
		const fallback = position === 'bottom' ? colors.long : colors.short;
		items.push({
			name: 'barSignal',
			points: [
				{ timestamp: bars[i].timestamp, value: position === 'top' ? bars[i].high : bars[i].low }
			],
			extendData: {
				postion: position,
				text: String(row.text ?? '').slice(0, 24),
				bgColor: safeColor(row.color ?? row.bgColor, fallback)
			},
			groupId: AGENT_GROUP,
			lock: true,
			visible: true
		});
	}
	return { items, skipped: rows.length - items.length };
}

export function buildOverlays(overlays: unknown, bars: readonly Bar[]): Built<OverlaySpec> {
	const items: OverlaySpec[] = [];
	const rows = asRows(overlays);
	for (const row of rows) {
		const name = typeof row.name === 'string' ? row.name : '';
		if (!AGENT_OVERLAYS.has(name) || !Array.isArray(row.points)) continue;
		const points: OverlaySpec['points'] = [];
		for (const p of row.points.slice(0, 32)) {
			const point = p as Record<string, unknown>;
			const ts = point && typeof point === 'object' ? pickTime(point, timeKeys) : undefined;
			const value =
				point && typeof point === 'object' ? finite(point.price ?? point.value) : undefined;
			const i = ts === undefined ? -1 : barIndex(bars, ts);
			if (i < 0 || value === undefined) break;
			points.push({ timestamp: bars[i].timestamp, value });
		}
		if (!points.length || points.length !== (row.points as unknown[]).slice(0, 32).length) continue;
		const text = typeof row.text === 'string' ? row.text.slice(0, 200) : undefined;
		const color = row.color === undefined ? undefined : safeColor(row.color, '');
		items.push({
			name,
			points,
			extendData:
				name === 'note'
					? { in_text: text ?? '', in_color: color || undefined, line_color: color || undefined }
					: text,
			styles: color ? { line: { color }, polygon: { color, borderColor: color } } : undefined,
			groupId: AGENT_GROUP,
			lock: true,
			visible: true
		});
	}
	return { items, skipped: rows.length - items.length };
}

export function buildSeries(series: unknown, bars: readonly Bar[]): Built<SeriesSpec> {
	const items: SeriesSpec[] = [];
	const rows = asRows(series);
	for (const row of rows) {
		if (!Array.isArray(row.points)) continue;
		const values: Record<number, number> = {};
		let n = 0;
		for (const p of row.points.slice(0, 20000)) {
			const point = p as Record<string, unknown>;
			const ts = point && typeof point === 'object' ? pickTime(point, timeKeys) : undefined;
			const value = point && typeof point === 'object' ? finite(point.value ?? point.v) : undefined;
			const i = ts === undefined ? -1 : barIndex(bars, ts);
			if (i < 0 || value === undefined) continue;
			values[bars[i].timestamp] = value;
			n++;
		}
		if (!n) continue;
		items.push({
			name: String(row.name ?? 'series').slice(0, 24) || 'series',
			pane: row.pane === 'main' ? 'main' : 'sub',
			values
		});
	}
	return { items, skipped: rows.length - items.length };
}

/** highlight: a single bar becomes a vertical line, a range a translucent rectangle. */
export function buildHighlight(
	args: Record<string, unknown>,
	bars: readonly Bar[]
): OverlaySpec | undefined {
	const label = typeof args.label === 'string' ? args.label.slice(0, 40) : undefined;
	const base = { groupId: AGENT_GROUP, lock: true, visible: true, extendData: label };
	const at = finite(args.time_ms);
	if (at !== undefined) {
		const i = barIndex(bars, at);
		return i < 0
			? undefined
			: {
					...base,
					name: 'verticalStraightLine',
					points: [{ timestamp: bars[i].timestamp, value: bars[i].high }]
				};
	}
	const start = finite(args.start_ms),
		end = finite(args.end_ms);
	if (start === undefined || end === undefined || end < start) return undefined;
	const a = Math.max(barIndex(bars, start), 0),
		b = barIndex(bars, end);
	const last = b < 0 ? (end >= (bars.at(-1)?.timestamp ?? 0) ? bars.length - 1 : -1) : b;
	if (!bars.length || last < 0 || end < bars[0].timestamp) return undefined;
	let hi = -Infinity,
		lo = Infinity;
	for (let i = a; i <= last; i++) {
		hi = Math.max(hi, bars[i].high);
		lo = Math.min(lo, bars[i].low);
	}
	return {
		...base,
		name: 'rect',
		points: [
			{ timestamp: bars[a].timestamp, value: hi },
			{ timestamp: bars[last].timestamp, value: lo }
		],
		styles: {
			polygon: { style: 'stroke_fill', color: 'rgba(245,158,11,0.18)', borderColor: '#f59e0b' }
		}
	};
}

/** Trim a requested range to at most maxBars bars ending at its end. */
export function clampRange(
	startMS: number,
	endMS: number,
	tfSecs: number,
	maxBars: number
): [number, number] {
	const span = tfSecs * 1000 * maxBars;
	return endMS - startMS > span ? [endMS - span, endMS] : [startMS, endMS];
}

export const TIMEFRAME_PATTERN = /^[1-9]\d{0,3}[smhdw]$/;

type SymbolLike = {
	ticker: string;
	name?: string;
	shortName?: string;
	exchange?: string;
	market?: string;
};
const norm = (s: string) => s.toLowerCase().replace(/[^a-z0-9]/g, '');

/** Resolves a user/model symbol text against the loaded symbol list, preferring the current exchange/market. */
export function findSymbol<T extends SymbolLike>(
	all: readonly T[],
	query: string,
	current?: SymbolLike,
	hint?: { exchange?: string; market?: string }
): T | undefined {
	const q = norm(query);
	if (!q) return undefined;
	const exchange = hint?.exchange ?? current?.exchange,
		market = hint?.market ?? current?.market;
	const rank = (s: T) => (s.exchange === exchange ? 2 : 0) + (s.market === market ? 1 : 0);
	const best = (list: T[]) => list.sort((a, b) => rank(b) - rank(a))[0];
	const exact = all.filter(
		(s) =>
			s.ticker === query ||
			norm(s.ticker) === q ||
			(s.shortName && norm(s.shortName) === q) ||
			(s.name && norm(s.name) === q)
	);
	if (exact.length) return best(exact);
	const prefix = all.filter((s) => norm(s.ticker).startsWith(q));
	return prefix.length ? best(prefix) : undefined;
}
