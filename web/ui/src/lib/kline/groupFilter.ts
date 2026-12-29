export interface OrderFilter {
	symbol: string;
	strategy: string;
	enterTag: string;
	exitTag: string;
}

// The order filter of one group row: the search filter narrowed by the row's key. Tag keys are
// "<strategy>:<tag>", where the strategy name may itself contain colons.
export function groupOrderFilter(search: OrderFilter, groupBy: string, key: string): OrderFilter {
	const { symbol, strategy, enterTag, exitTag } = search;
	const filter = { symbol, strategy, enterTag, exitTag };
	if (groupBy === 'symbol') filter.symbol = key;
	else if (groupBy === 'strategy') filter.strategy = key;
	else if (groupBy === 'enterTag' || groupBy === 'exitTag') {
		const split = key.lastIndexOf(':');
		filter.strategy = key.slice(0, split);
		filter[groupBy] = key.slice(split + 1);
	}
	return filter;
}

// /orders selects closed orders with start_ms <= exit_at < stop_ms, while a group's time range ends at its
// last exit: the upper bound is pushed past it, or the newest order of every group is missing. 0 stays unbounded.
export function orderStopMS(lastExitMS: number): number {
	return lastExitMS > 0 ? lastExitMS + 1 : 0;
}
