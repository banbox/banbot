import type { DevGetFactorResearchAnalysisOutput } from '$lib/api.gen';
import { fmtNum, fmtPct } from '../format.ts';

/** The single-factor analysis the server builds from the evaluation events (research.Analysis). */
export type Analysis = NonNullable<DevGetFactorResearchAnalysisOutput>;
type Item<T> = NonNullable<T> extends readonly (infer U)[] ? U : never;
export type StrategyAnalysis = Item<Analysis['strategies']>;
export type ColumnAnalysis = Item<StrategyAnalysis['columns']>;
export type LabelAnalysis = Item<ColumnAnalysis['labels']>;
export type ICStats = NonNullable<LabelAnalysis['ic_stats']>;
export type Layers = NonNullable<LabelAnalysis['layers']>;
export type LayerStats = Item<Layers['layers']>;
export type Decay = NonNullable<ColumnAnalysis['decay']>;
export type LagCurve = Item<Decay['lag_curves']>;
export type HalfLifeLike = Decay['autocorrelation_half_life'];
export type Group = Item<LabelAnalysis['groups']>;
export type Redundancy = NonNullable<StrategyAnalysis['redundancy']>;
export type FactorReturn = Item<StrategyAnalysis['factor_returns']>;
export type Issue = Item<Analysis['issues']>;

export const LONG_SHORT = 'long_short';

/** Go encodes an empty slice as null in the generated types; read both as an empty list. */
export function list<T>(value: readonly T[] | null | undefined): readonly T[] {
	return value ?? [];
}

export const dash = '-';

/** A plain number; null, undefined and non-finite values are a dash, never 0. */
export function num(value: number | null | undefined, digits = 3): string {
	return fmtNum(value, { digits, minDigits: digits, grouping: false });
}

export function pct(value: number | null | undefined, digits = 2): string {
	return fmtPct(value, digits, { fixed: true });
}

/** A p-value: small values keep their order of magnitude instead of rounding to 0. */
export function pvalue(value: number | null | undefined): string {
	if (value === null || value === undefined || !Number.isFinite(value)) return dash;
	return value > 0 && value < 0.0001 ? '<0.0001' : value.toFixed(4);
}

export function count(value: number | null | undefined): string {
	return fmtNum(value, { digits: 0 });
}

/** Sign class for values that rise or fall; null and 0 are neutral. */
export function tone(value: number | null | undefined): '' | 'up' | 'down' {
	return value === null || value === undefined || value === 0 ? '' : value > 0 ? 'up' : 'down';
}

/** Label horizon as text: 3600000 -> 1h. 0 (unknown) is a dash. */
export function duration(ms: number | null | undefined): string {
	if (ms === null || ms === undefined || !Number.isFinite(ms) || ms <= 0) return dash;
	const units: [number, string][] = [
		[86_400_000, 'd'],
		[3_600_000, 'h'],
		[60_000, 'm'],
		[1000, 's']
	];
	for (const [size, name] of units) {
		if (ms >= size) return `${fmtNum(ms / size, { digits: 1, grouping: false })}${name}`;
	}
	return `${fmtNum(ms, { digits: 0 })}ms`;
}

/** The label with the factor column it belongs to, in the server's order. */
export function labelsOf(
	strategy: StrategyAnalysis | undefined,
	column: string
): readonly LabelAnalysis[] {
	return list(list(strategy?.columns).find((c) => c.column === column)?.labels);
}

/** One entry of the quantile NAV chart. */
export type NavLine = {
	key: string;
	label: string;
	points: [number, number][];
	longShort: boolean;
};

/**
 * The NAV curves of a layered backtest at the end time of every period (a leading 1 at the first decision). Only
 * finite values are kept so a gap is never drawn as a drop to 0. basis picks the net or the gross NAV.
 */
export function navLines(layers: Layers | null | undefined, basis: 'net' | 'gross'): NavLine[] {
	if (!layers) return [];
	const decisions = list(layers.decision_times);
	const ends = list(layers.end_times);
	return list(layers.layers).map((layer) => {
		const nav = list(basis === 'net' ? layer.net_nav : layer.gross_nav);
		const points: [number, number][] = [];
		nav.forEach((value, i) => {
			const time = i === 0 ? decisions[0] : ends[i - 1];
			if (time !== undefined && Number.isFinite(value)) points.push([time, value]);
		});
		return {
			key: layer.layer,
			label: layer.layer === LONG_SHORT ? layer.layer : layer.layer.toUpperCase(),
			points,
			longShort: layer.layer === LONG_SHORT
		};
	});
}

/**
 * Colors of n ordered quantiles, q1 (lowest factor values) first: one hue, lightness stepping monotonically so
 * the order reads from light to dark (dark theme: dim to bright, against the darker ground).
 */
export function quantileColors(n: number, dark: boolean): string[] {
	const [from, to] = dark ? [0.5, 0.88] : [0.84, 0.4];
	return Array.from({ length: n }, (_, i) => {
		const t = n > 1 ? i / (n - 1) : 1;
		return `oklch(${(from + (to - from) * t).toFixed(3)} 0.14 255)`;
	});
}

/** The largest quantile count among the labels: strategies may use different counts. */
export function quantileCount(strategy: StrategyAnalysis | undefined): number {
	let most = 0;
	for (const column of list(strategy?.columns)) {
		for (const label of list(column.labels))
			most = Math.max(most, list(label.quantile_means).length);
	}
	return most;
}

export type LagRow = {
	lag: number;
	sections: number;
	meanIC: number | null;
	meanRankIC: number | null;
	retention: number | null;
};

export function lagRows(curve: LagCurve | undefined): LagRow[] {
	return list(curve?.points).map((p) => ({
		lag: p.lag,
		sections: p.sections,
		meanIC: p.mean_ic,
		meanRankIC: p.mean_rank_ic,
		retention: p.retention
	}));
}

/** The retention-by-lag series: only lags with a retention value. */
export function retentionPoints(curve: LagCurve | undefined): [number, number][] {
	return lagRows(curve).flatMap((row) =>
		row.retention === null ? [] : [[row.lag, row.retention] as [number, number]]
	);
}
