export type Point = [number, number];
export type TimeWindow = [number, number];
export type Line = { label: string; points: Point[] };
/**
 * The parts of a backtest report (detail.json, /dev/bt_research_curve) the research views read. dailyReturns
 * (rows of [UTC day end ms, simple return as a fraction]), annualDays and annualReturn* are computed by the
 * backend (metrics.ObservationReturns, MeasuresByReturns); a report from before them lacks the fields.
 */
export type Curve = {
	plots?: { labels?: string[]; real?: number[] };
	dailyEquity?: Point[];
	dailyReturns?: Point[] | null;
	annualDays?: number;
	annualDaysSource?: string;
	annualReturnPct?: number | null;
	annualReturnDays?: number;
	annualReturnMethod?: string;
	annualReturnReason?: string;
};
/** market: market label; venue: its data venue. */
export type Benchmark = { symbol: string; venue: string; market: string; points: Point[] };

export function equityPoints(report: Curve | null | undefined): Point[] {
	const { labels, real } = report?.plots ?? {};
	const points: Point[] = [];
	if (labels?.length === real?.length && labels && real) {
		for (let i = 0; i < labels.length; i++) {
			const time = Date.parse(labels[i].replace(' ', 'T') + 'Z');
			if (
				Number.isFinite(time) &&
				Number.isFinite(real[i]) &&
				(!points.length || time > points.at(-1)![0])
			) {
				points.push([time, real[i]]);
			}
		}
	}
	if (points.length >= 2) return points;
	return (
		report?.dailyEquity?.filter(
			([time, value], index, rows) =>
				Number.isFinite(time) &&
				Number.isFinite(value) &&
				(index === 0 || time > rows[index - 1][0])
		) ?? []
	);
}

export function returnPoints(points: Point[], initial?: number): Point[] {
	const base = initial && initial > 0 ? initial : points[0]?.[1];
	return base > 0 ? points.map(([time, value]) => [time, (value / base - 1) * 100]) : [];
}

export function drawdownPoints(points: Point[]): Point[] {
	let peak = 0;
	return points.flatMap(([time, value]) => {
		peak = Math.max(peak, value);
		return peak > 0 ? [[time, (value / peak - 1) * 100] as Point] : [];
	});
}

export function normalizeWindow(bounds: TimeWindow, a: number, b: number): TimeWindow | null {
	if (!Number.isFinite(a) || !Number.isFinite(b)) return null;
	const start = Math.max(bounds[0], Math.min(a, b));
	const end = Math.min(bounds[1], Math.max(a, b));
	return start < end ? [Math.round(start), Math.round(end)] : null;
}

export function inputMatch(reference: unknown, candidate: unknown): boolean | null {
	return typeof reference === 'string' && typeof candidate === 'string'
		? reference === candidate
		: null;
}

export function csvCell(value: string): string {
	const safe = /^(?:\s*[=+@\-＝＋＠－]|[\t\r\n])/.test(value) ? "'" + value : value;
	return '"' + safe.replaceAll('"', '""') + '"';
}

export function benchmarkCSV(benchmark: Benchmark): string {
	return (
		[
			'time_utc,exchange,market,symbol,buy_hold_return_pct',
			...benchmark.points.map(([time, percent]) =>
				[
					new Date(time).toISOString(),
					...[benchmark.venue, benchmark.market, benchmark.symbol].map(csvCell),
					percent
				].join(',')
			)
		].join('\n') + '\n'
	);
}
