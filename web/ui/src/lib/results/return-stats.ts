import type { Point, TimeWindow } from './research';

/** Observations of the rolling Sharpe window (a window is that many consecutive observation-day returns). */
export const rollingWindow = 30;

/** detail.json annualReturnMethod of the one definition the backend uses (metrics.AnnualReturnMethod). */
export const annualReturnMethod = 'cagr_observation_days';

/**
 * Observation days per year Sharpe annualises with: metrics.FactorPeriods(annualDays), the report's annualDays
 * rounded to a whole number (at least 1). null when annualDays is not a positive finite number: the UI then
 * shows no annualised figure instead of assuming 365.
 */
export function periodsPerYear(annualDays: number | null | undefined): number | null {
	return typeof annualDays === 'number' && Number.isFinite(annualDays) && annualDays > 0
		? Math.max(1, Math.round(annualDays))
		: null;
}

function summarize(values: number[]) {
	let mean = 0;
	let squaredDeviations = 0;
	let positive = 0;
	values.forEach((value, index) => {
		const delta = value - mean;
		mean += delta / (index + 1);
		squaredDeviations += delta * (value - mean);
		if (value > 0) positive++;
	});
	return {
		mean: values.length ? mean : null,
		deviation:
			values.length > 1 ? Math.sqrt(Math.max(0, squaredDeviations) / (values.length - 1)) : null,
		// the deviation Sharpe uses (metrics.CalcMeasures): divided by n, not n-1
		populationDeviation:
			values.length > 1 ? Math.sqrt(Math.max(0, squaredDeviations) / values.length) : 0,
		positive: values.length ? (100 * positive) / values.length : null
	};
}

/**
 * The Sharpe ratio of metrics.MeasuresByReturns: risk-free rate 0, mean over the population standard deviation
 * of the observation-day returns, times sqrt(periodsPerYear) when that is above 1. 0 for a flat or single return,
 * null without returns or without a usable annualDays. Scale free: returns may be fractions or percent.
 */
export function sharpeByReturns(
	returns: number[],
	annualDays: number | null | undefined
): number | null {
	const periods = periodsPerYear(annualDays);
	if (periods === null || !returns.length) return null;
	const { mean, populationDeviation } = summarize(returns);
	if (mean === null || populationDeviation === 0) return 0;
	const ratio = mean / populationDeviation;
	return periods > 1 ? ratio * Math.sqrt(periods) : ratio;
}

export type AnnualReturnView =
	| { status: 'ready'; pct: number; days: number }
	| { status: 'unavailable'; reason: string; days: number }
	| { status: 'old' };

/**
 * The annualised return of a report as the backend computed it (detail.json annualReturnPct / annualReturnDays /
 * annualReturnReason): never recomputed here. 'old' is a report that predates the fields.
 */
export function annualReturnView(
	detail:
		| {
				annualReturnPct?: number | null;
				annualReturnDays?: number | null;
				annualReturnReason?: string | null;
		  }
		| null
		| undefined
): AnnualReturnView {
	if (!detail || detail.annualReturnPct === undefined) return { status: 'old' };
	const days = detail.annualReturnDays ?? 0;
	if (typeof detail.annualReturnPct === 'number' && Number.isFinite(detail.annualReturnPct))
		return { status: 'ready', pct: detail.annualReturnPct, days };
	return { status: 'unavailable', reason: detail.annualReturnReason || 'unknown', days };
}

function validPoints(rows: Point[], minimum: number, inclusive: boolean): boolean {
	return (
		Array.isArray(rows) &&
		rows.every(
			(row, index) =>
				Array.isArray(row) &&
				row.length === 2 &&
				Number.isSafeInteger(row[0]) &&
				Math.abs(row[0]) <= 8.64e15 &&
				Number.isFinite(row[1]) &&
				(inclusive ? row[1] >= minimum : row[1] > minimum) &&
				(index === 0 || row[0] > rows[index - 1][0])
		)
	);
}

/**
 * Statistics of the observation-day returns a report carries (detail.json dailyReturns: rows of [UTC day end ms,
 * simple return as a fraction]). The backend picks the observation days, so a market with a calendar has no
 * weekend rows and consecutive rows are consecutive observations. Outputs are percent except the rolling
 * Sharpe, which is annualised with the report's annualDays (see sharpeByReturns).
 */
export function savedReturnStats(
	returns: Point[] | null | undefined,
	annualDays: number | null | undefined
) {
	if (returns == null) return { status: 'old' } as const;
	if (!validPoints(returns, -1, true)) return { status: 'invalid' } as const;
	if (returns.length < 1) return { status: 'empty' } as const;

	const daily: Point[] = returns.map(([time, value]) => [time, value * 100]);
	const total = (returns.reduce((growth, [, value]) => growth * (1 + value), 1) - 1) * 100;
	const values = daily.map(([, value]) => value);
	const { mean, deviation, positive } = summarize(values);
	if (
		!Number.isFinite(total) ||
		(mean !== null && !Number.isFinite(mean)) ||
		(deviation !== null && !Number.isFinite(deviation))
	)
		return { status: 'invalid' } as const;
	return {
		status: 'ready',
		total,
		count: daily.length,
		mean,
		volatility: deviation,
		positive,
		monthly: monthlyReturns(daily),
		rolling: rollingSharpe(returns, annualDays),
		histogram: histogram(values)
	} as const;
}

function monthlyReturns(daily: Point[]) {
	const months = new Map<string, number>();
	for (const [time, change] of daily) {
		// Midnight timestamps label the end of the preceding UTC day.
		const month = new Date(time - 1).toISOString().split('T')[0].slice(0, -3);
		months.set(month, (months.get(month) ?? 1) * (1 + change / 100));
	}
	return [...months].flatMap(([month, growth]) =>
		Number.isFinite((growth - 1) * 100) ? [{ month, value: (growth - 1) * 100 }] : []
	);
}

/** Sharpe of every window of rollingWindow consecutive observation-day returns, stamped with the window's last day. */
function rollingSharpe(returns: Point[], annualDays: number | null | undefined): Point[] {
	const series: Point[] = [];
	const values = returns.map(([, value]) => value);
	for (let i = rollingWindow - 1; i < returns.length; i++) {
		const ratio = sharpeByReturns(values.slice(i + 1 - rollingWindow, i + 1), annualDays);
		if (ratio !== null && Number.isFinite(ratio)) series.push([returns[i][0], ratio]);
	}
	return series;
}

function histogram(values: number[]) {
	if (!values.length) return [];
	let min = Infinity;
	let max = -Infinity;
	for (const value of values) {
		min = Math.min(min, value);
		max = Math.max(max, value);
	}
	if (min === max) return [{ min, max, count: values.length }];
	const count = Math.min(12, Math.ceil(Math.sqrt(values.length)));
	const width = (max - min) / count;
	const bins = Array.from({ length: count }, (_, i) => ({
		min: min + i * width,
		max: i === count - 1 ? max : min + (i + 1) * width,
		count: 0
	}));
	for (const value of values) bins[Math.min(count - 1, Math.floor((value - min) / width))].count++;
	return bins;
}

/**
 * Strategy against buy-and-hold over the days both series have. The active return of an observation is the
 * strategy's return minus the benchmark's over two adjacent observations of the equity series that both match a
 * benchmark day. Tracking error and information ratio annualise with the report's annualDays like the Sharpe
 * ratio (population deviation, sqrt(periodsPerYear)); both are null without a usable annualDays.
 */
export function benchmarkExcess(
	equity: Point[],
	benchmark: Point[],
	annualDays: number | null | undefined,
	bounds?: TimeWindow | null
) {
	if (!validPoints(equity, 0, true) || !validPoints(benchmark, -100, false)) return null;

	type Match = { time: number; index: number; equity: number; benchmark: number };
	let first: Match | undefined;
	let last: Match | undefined;
	let benchmarkIndex = 0;
	const active: number[] = [];
	for (const [index, [time, value]] of equity.entries()) {
		if (bounds && time < bounds[0]) continue;
		if (bounds && time > bounds[1]) break;
		while (benchmarkIndex < benchmark.length && benchmark[benchmarkIndex][0] < time)
			benchmarkIndex++;
		const point = benchmark[benchmarkIndex];
		if (!point) break;
		if (point[0] !== time) continue;
		const match = { time, index, equity: value, benchmark: 1 + point[1] / 100 };
		first ??= match;
		if (last && index - last.index === 1 && last.equity > 0) {
			active.push((value / last.equity - match.benchmark / last.benchmark) * 100);
		}
		last = match;
	}
	if (!first || !last || first.time === last.time || first.equity <= 0) return null;
	const strategyReturn = (last.equity / first.equity - 1) * 100;
	const benchmarkReturn = (last.benchmark / first.benchmark - 1) * 100;
	const excess = strategyReturn - benchmarkReturn;
	if (![strategyReturn, benchmarkReturn, excess].every(Number.isFinite)) return null;
	const periods = periodsPerYear(annualDays);
	const { populationDeviation } = summarize(active);
	const trackingError =
		periods !== null && active.length ? populationDeviation * Math.sqrt(periods) : null;
	const ratio = sharpeByReturns(active, annualDays);
	return {
		start: first.time,
		end: last.time,
		strategyReturn,
		benchmarkReturn,
		excess,
		activeCount: active.length,
		trackingError: trackingError !== null && Number.isFinite(trackingError) ? trackingError : null,
		informationRatio: ratio !== null && Number.isFinite(ratio) ? ratio : null
	};
}
