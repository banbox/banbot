// advice.json of a replay backtest and its warnings. The file is read from a report directory, so every value
// is checked before it is shown.

export interface AdviceRun {
	mode: string;
	file: string;
	file_hash: string;
	records: number;
	models: string[];
	on_miss: string;
	recorded_ms: [number, number];
	covered_ms: [number, number][];
	entries: Record<
		'hit' | 'gap' | 'miss' | 'passed' | 'scaled' | 'scaled_refused' | 'blocked',
		number
	> & {
		by_reason: Record<string, number>;
	};
	views: number;
	view_gaps: number;
	view_misses: number;
	first_miss_ms: number;
	before_model_cutoff?: boolean;
}

export interface AdviceWarning {
	code: string;
	severity: string;
	message: string;
	messageZh: string;
}

export function readAdviceRun(value: unknown): AdviceRun | null {
	const run = value as AdviceRun | null | undefined;
	if (!run || typeof run.mode !== 'string' || typeof run.entries !== 'object' || !run.entries)
		return null;
	return {
		...run,
		models: Array.isArray(run.models) ? run.models.map(String) : [],
		covered_ms: Array.isArray(run.covered_ms) ? run.covered_ms : []
	};
}

/** The advice warnings among the distortion warnings of a report. */
export function adviceWarnings(warnings: unknown): AdviceWarning[] {
	if (!Array.isArray(warnings)) return [];
	return warnings.filter((w): w is AdviceWarning => String(w?.code).startsWith('ADVICE_'));
}

/** Share of the recorded range with a posture, or null when the range is empty. */
export function coveredShare(run: AdviceRun): number | null {
	const [from, to] = run.recorded_ms ?? [0, 0];
	if (!(to > from)) return null;
	const covered = run.covered_ms.reduce((sum, [a, b]) => sum + Math.max(0, b - a), 0);
	return Math.min(1, covered / (to - from));
}
