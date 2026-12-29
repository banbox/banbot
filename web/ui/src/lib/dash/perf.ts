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

export interface HoldDurations {
	wins: number;
	draws: number;
	losses: number;
}

/** The mean hold seconds per outcome class of a performance response (`durations`); zero without one. */
export function perfDurations(d: Partial<HoldDurations> | null | undefined): HoldDurations {
	return { wins: d?.wins ?? 0, draws: d?.draws ?? 0, losses: d?.losses ?? 0 };
}

/** Backend hold seconds as `[Nd ]HH:mm`; "-" when the class has no orders. */
export function fmtHold(secs: number): string {
	if (!secs || secs <= 0) return '-';
	const mins = Math.round(secs / 60);
	const pad = (n: number) => String(n).padStart(2, '0');
	const days = Math.floor(mins / 1440);
	const clock = `${pad(Math.floor((mins % 1440) / 60))}:${pad(mins % 60)}`;
	return days > 0 ? `${days}d ${clock}` : clock;
}

/** The most pairs a performance request may name (the server refuses a longer list). */
export const MAX_PAIR_FILTER = 100;

export type PairFilter = 'all' | 'none' | 'some' | 'too_many';

/**
 * What the checked pairs ask for: every pair checked needs no filter, so it has no limit; a partial selection
 * of more than MAX_PAIR_FILTER names cannot be requested.
 */
export function pairFilter(selected: number, total: number): PairFilter {
	if (selected >= total) return 'all';
	if (selected === 0) return 'none';
	return selected > MAX_PAIR_FILTER ? 'too_many' : 'some';
}

/** Whether one more pair may be checked: not past the limit, unless it completes "all". */
export function canCheckPair(selected: number, total: number): boolean {
	return selected < MAX_PAIR_FILTER || selected + 1 >= total;
}

/** The backend profit factor as text. null means no closed order lost: "∞" when some won, "-" otherwise. */
export function fmtProfitFactor(value: number | null | undefined, winNum: number): string {
	if (value === null || value === undefined) return winNum > 0 ? '∞' : '-';
	return value.toFixed(2);
}
