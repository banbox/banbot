// Per-strategy / per-market daily contribution to the account equity. The numbers are the backend's
// (backtest detail.json `strategyEquity`, live/paper GET /api/bot/strategy_equity); this module only reshapes them
// into chart lines. Series are cumulative contributions, so the account line is drawn as equity minus the
// starting equity to share the axis; nothing is summed or recomputed.
import type { Line } from './research';

export type EquityDimKey = 'strategies' | 'markets';

export interface StrategyEquityView {
	currency: string;
	initial: number;
	dates: number[];
	equity: number[];
	strategies: { series: Record<string, number[]>; unattributed: number[] };
	markets: { series: Record<string, number[]>; unattributed: number[] };
	sumRule: string;
}

const SCHEMA_VERSION = 1;

function numbers(value: unknown, length: number): number[] | null {
	if (!Array.isArray(value) || value.length !== length) return null;
	return value.every((v) => typeof v === 'number' && Number.isFinite(v))
		? (value as number[])
		: null;
}

function readDim(raw: unknown, length: number): StrategyEquityView['strategies'] | null {
	const dim = raw as { series?: Record<string, unknown>; unattributed?: unknown } | null;
	if (!dim || typeof dim !== 'object') return null;
	const unattributed = length ? numbers(dim.unattributed, length) : [];
	if (!unattributed) return null;
	const series: Record<string, number[]> = {};
	for (const [name, values] of Object.entries(dim.series ?? {})) {
		const row = length ? numbers(values, length) : [];
		if (!row) return null;
		series[name] = row;
	}
	return { series, unattributed };
}

/**
 * Reads a backend strategy-equity block. Returns null when the block is absent (a report that predates it), has
 * another schema version or an inconsistent shape; a block without days is returned with empty `dates`.
 */
export function readStrategyEquity(raw: unknown): StrategyEquityView | null {
	const block = raw as Record<string, unknown> | null | undefined;
	if (!block || typeof block !== 'object' || block.schema_version !== SCHEMA_VERSION) return null;
	const dates = Array.isArray(block.dates) ? (block.dates as unknown[]) : [];
	if (!dates.every((d) => typeof d === 'number' && Number.isFinite(d))) return null;
	const equity = dates.length ? numbers(block.equity, dates.length) : [];
	const strategies = readDim(block.strategies, dates.length);
	const markets = readDim(block.markets, dates.length);
	if (!equity || !strategies || !markets) return null;
	return {
		currency: typeof block.currency === 'string' ? block.currency : '',
		initial: typeof block.initial === 'number' ? block.initial : 0,
		dates: dates as number[],
		equity,
		strategies,
		markets,
		sumRule: typeof block.sum_rule === 'string' ? block.sum_rule : ''
	};
}

/** Whether the view has any series to draw (days and at least one contribution or the account line). */
export function hasDays(view: StrategyEquityView): boolean {
	return view.dates.length >= 2;
}

/**
 * Chart lines of one dimension: the account line first, then the named series (largest final magnitude first, so
 * the colours stay stable while the list is long), then the unattributed remainder.
 */
export function equityLines(
	view: StrategyEquityView,
	dim: EquityDimKey,
	labels: { account: string; unattributed: string }
): Line[] {
	const at = (values: number[]): Line['points'] => view.dates.map((t, i) => [t, values[i]]);
	const block = view[dim];
	const named = Object.entries(block.series)
		.sort(
			(a, b) =>
				Math.abs(b[1][b[1].length - 1] ?? 0) - Math.abs(a[1][a[1].length - 1] ?? 0) ||
				a[0].localeCompare(b[0])
		)
		.map(([name, values]) => ({ label: name, points: at(values) }));
	return [
		{ label: labels.account, points: at(view.equity.map((v) => v - view.initial)) },
		...named,
		{ label: labels.unattributed, points: at(block.unattributed) }
	];
}
