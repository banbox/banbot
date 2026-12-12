export interface OverlaySeriesRow {
	TimeMS: number;
	Values: Record<string, unknown> | null;
}

export interface OverlaySeriesPage {
	data: OverlaySeriesRow[] | null;
	fields: { Name: string }[] | null;
}

const pageSize = 1000;
const maxRows = 20000;

export async function readOverlaySeries(
	page: (start: number, limit: number) => Promise<OverlaySeriesPage>,
	start: number,
	end: number,
	active: () => boolean
) {
	const rows: OverlaySeriesRow[] = [];
	const fields = new Set<string>();
	while (start < end && active()) {
		const limit = Math.min(pageSize, maxRows + 1 - rows.length);
		const result = await page(start, limit);
		if (!active()) return;
		const chunk = result.data ?? [];
		if (rows.length + chunk.length > maxRows) return { rows: [], fields: [], limited: true };
		for (const field of result.fields ?? []) fields.add(field.Name);
		for (const row of chunk) {
			if (!Number.isSafeInteger(row.TimeMS) || row.TimeMS < start || row.TimeMS >= end) {
				throw new Error('Invalid series timestamp');
			}
			start = row.TimeMS + 1;
			rows.push(row);
			for (const key of Object.keys(row.Values ?? {})) fields.add(key);
		}
		if (chunk.length < limit) break;
	}
	if (active()) return { rows, fields: [...fields], limited: false };
}

export function alignOverlaySeries(
	bars: readonly { timestamp: number }[],
	step: number,
	rows: readonly OverlaySeriesRow[],
	field: string
) {
	const values = new Map<number, number>();
	const inspection: OverlaySeriesRow[] = [];
	const candles = [...new Set(bars.map((bar) => bar.timestamp))].sort((a, b) => a - b);
	let i = 0;
	for (const [index, start] of candles.entries()) {
		const end = Math.min(start + step, candles[index + 1] ?? Infinity);
		while (i < rows.length && rows[i].TimeMS < start) inspection.push(rows[i++]);

		const first = i;
		while (i < rows.length && rows[i].TimeMS < end) inspection.push(rows[i++]);
		if (i === first) {
			inspection.push({ TimeMS: start, Values: null });
			continue;
		}

		// The last observation in a candle determines whether the plot has a point or a gap.
		const last = rows[i - 1].Values;
		if (!last || !Object.hasOwn(last, field)) continue;
		const raw = last[field];
		const value = typeof raw === 'bigint' ? Number(raw) : raw;
		if (typeof value === 'number' && Number.isFinite(value)) values.set(start, value);
	}
	while (i < rows.length) inspection.push(rows[i++]);
	return { values, inspection };
}
