// The performance page shows the backend's numbers: the request total and every group's win rate come from
// GET /api/bot/performance (`total`, `items[].winRate`); nothing here derives a statistic from other fields.

export interface PerfTotals {
	profitSum: number;
	winNum: number;
	closeNum: number;
	winRate: number;
}

interface PerfGroup {
	profitSum?: number | null;
	winNum?: number | null;
	closeNum?: number | null;
	winRate?: number | null;
}

/** The request total of a performance response; all zero when the response has none. */
export function perfTotals(total: PerfGroup | null | undefined): PerfTotals {
	return {
		profitSum: total?.profitSum ?? 0,
		winNum: total?.winNum ?? 0,
		closeNum: total?.closeNum ?? 0,
		winRate: total?.winRate ?? 0
	};
}

/** A backend win rate (0..1) as a percentage text; "-" for a group without closed orders. */
export function fmtWinRate(row: PerfGroup, digits = 0): string {
	return row.closeNum ? `${((row.winRate ?? 0) * 100).toFixed(digits)}%` : '-';
}
