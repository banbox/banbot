/** What the board's strategy progress panel shows for the latest execution status request. */
export function progressView(
	status: { strategy_jobs?: unknown[] } | null,
	failed: boolean
): 'loading' | 'error' | 'empty' | 'list' {
	if (!status) return failed ? 'error' : 'loading';
	return status.strategy_jobs?.length ? 'list' : 'empty';
}
