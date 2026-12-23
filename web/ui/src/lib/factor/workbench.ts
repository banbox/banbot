export const fieldKeys = [
	'definition',
	'expressions',
	'portfolio.builder',
	'portfolio.mode',
	'portfolio.k',
	'portfolio.long_notional',
	'portfolio.short_notional'
] as const;

export type Fields = Partial<Record<(typeof fieldKeys)[number], string>>;
export type Policy = { index: number; name: string; fields: Fields };
export type Draft = { config?: string; policies: Policy[] };
export type Run = { id: string; status: 'running' | 'done' | 'failed'; error?: string };
export const artifactKinds = ['summary', 'evaluation', 'portfolio', 'panel'] as const;
export type ArtifactKind = (typeof artifactKinds)[number];
/** The analysis tab is built from the whole output, the others page through its rows. */
export type ResultTab = 'analysis' | ArtifactKind;
export type ArtifactPage = { rows: unknown[]; next?: number };

export const sampleConfig = `wallet_amounts: {USD: 10000}
execution: {funding_policy: explicit-zero}
run_policy:
  - name: Momentum
    engine: factor
    run_timeframes: [1h]
    archive: example.gob
    # With bar-close prices the first price after a decision is the next bar's close,
    # so targets must stay valid for one bar (default 60000 ms is for tick or 1m streams).
    decision: {expiry_ms: 3600000}
    prices: {source: kline, timeframe: 1h, field: close}
    portfolio: {k: 3, long_notional: 0.5, short_notional: 0.5, mode: full}
    expressions:
      schema_version: 1
      timeframe: 1h
      bindings:
        kline: {source: kline, timeframe: 1h}
      params: {window: 24}
      outputs:
        momentum: 'cs.zscore(ts.return(positive(kline.close), param.window))'
      combine: {method: equal}
    # optional stock-selection funnel (conditions, then rank and top N):
    # screen:
    #   steps:
    #     - {name: liquid, expr: 'ts.sma(kline.volume, 20) > 1e6'}
    #   rank: {expr: 'cs.zscore(ts.return(kline.close, 20))', order: desc}
    #   top: 20
`;

export function changedFields(original: Fields, edited: Fields): Record<string, string | null> {
	const changes: Record<string, string | null> = {};
	for (const key of fieldKeys) {
		const value = edited[key] ?? '';
		if (value !== (original[key] ?? '')) changes[key] = value.trim() ? value : null;
	}
	return changes;
}

export function nextOffset(current: number, page: ArtifactPage): number | undefined {
	const next = page.next;
	if (next !== undefined && Number.isSafeInteger(next) && next > current) return next;
}

function record(value: unknown): Record<string, unknown> {
	return value && typeof value === 'object' && !Array.isArray(value)
		? (value as Record<string, unknown>)
		: {};
}

export function artifactTitle(value: unknown): string {
	const row = record(value);
	const report = record(row.Report);
	const kind = typeof row.Kind === 'string' ? row.Kind : '';
	const time = row.DecisionTime ?? report.DecisionTime;
	const date = typeof time === 'number' && time > 0 ? new Date(time) : null;
	const timestamp = date && Number.isFinite(date.getTime()) ? date.toISOString() : '';
	return [kind, timestamp].filter(Boolean).join(' · ');
}

function numeric(value: unknown): number | null {
	const metric = record(value);
	if (
		metric.Validity === 'valid' &&
		typeof metric.Value === 'number' &&
		Number.isFinite(metric.Value)
	) {
		return metric.Value;
	}
	return null;
}

export function evaluationMetrics(value: unknown) {
	const columns = record(record(record(value).Report).Columns);
	return Object.entries(columns).flatMap(([column, metrics]) =>
		Object.entries(record(record(metrics).Labels)).map(([label, raw]) => {
			const metrics = record(raw);
			const quintiles = Array.isArray(metrics.QuintileReturns) ? metrics.QuintileReturns : [];
			return {
				column,
				label,
				ic: numeric(metrics.IC),
				rankIC: numeric(metrics.RankIC),
				quintiles: quintiles.map(numeric)
			};
		})
	);
}
