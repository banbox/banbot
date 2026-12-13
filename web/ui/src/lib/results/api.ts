import { getApi } from '$lib/netio';

interface FactorDecision {
	line: number;
	time: number;
	portfolioId: string;
}

interface FactorPanelRow {
	SID: number;
	Column: string;
	Value: unknown;
	Validity: string;
}

export interface FactorTimeline {
	decisions: FactorDecision[];
	more: boolean;
	next_cursor?: string;
	partial: boolean;
	decision?: unknown;
	acceptance?: unknown;
	resolved?: unknown;
	panel?: FactorPanelRow[];
	ambiguous?: boolean;
	panelTruncated?: boolean;
}

export async function getFactorTimeline(
	taskID: string,
	result: number,
	cursor: string,
	line: number
) {
	const response = await getApi('/dev/bt_factor_timeline', {
		task_id: taskID,
		result,
		cursor: cursor || undefined,
		line
	});
	if (response.code !== 200 || !Array.isArray(response.decisions)) {
		throw new Error(response.msg || String(response.code));
	}
	return response as typeof response & FactorTimeline;
}
