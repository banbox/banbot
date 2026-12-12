// Cursor paging shared by the dashboard lists: a list route answers one bounded page with next_cursor, and the
// client follows the cursor until the list ends or the page budget is spent.

export type PageResult = {
	code: number;
	msg?: string;
	items?: unknown;
	next_cursor?: unknown;
	[key: string]: unknown;
};

/** Pages loaded per list. One page holds at most 50 approvals, so the budget bounds a list at 1000. */
export const MAX_PAGES = 20;

/**
 * Loads a whole list: the first page keeps its other fields (counters, flags) and its items are followed by the
 * items of every next page. A failing later page keeps what was loaded; a spent budget or a failure leaves
 * next_cursor set so the caller can continue with loadMore.
 */
export async function loadAllPages<R extends PageResult>(
	fetchPage: (cursor?: string) => Promise<R>,
	maxPages = MAX_PAGES
): Promise<R> {
	const first = await fetchPage();
	if (first.code !== 200 || !Array.isArray(first.items)) return first;
	return followPages(first, first.items, cursorOf(first), fetchPage, maxPages - 1);
}

/** Loads further pages after cursor and appends them to loaded; the reply keeps the fields of base. */
export async function loadMore<R extends PageResult>(
	base: R,
	loaded: unknown[],
	cursor: string,
	fetchPage: (cursor?: string) => Promise<R>,
	maxPages = MAX_PAGES
): Promise<R> {
	return followPages(base, loaded, cursor, fetchPage, maxPages);
}

async function followPages<R extends PageResult>(
	base: R,
	loaded: unknown[],
	start: string | undefined,
	fetchPage: (cursor?: string) => Promise<R>,
	budget: number
): Promise<R> {
	const items = [...loaded];
	const seen = new Set<string>();
	let cursor = start;
	while (cursor && budget-- > 0) {
		if (seen.has(cursor)) break; // a cursor that repeats would never end
		seen.add(cursor);
		const page = await fetchPage(cursor);
		if (page.code !== 200 || !Array.isArray(page.items)) break;
		items.push(...page.items);
		cursor = cursorOf(page);
	}
	return { ...base, items, next_cursor: cursor };
}

function cursorOf(page: PageResult): string | undefined {
	return typeof page.next_cursor === 'string' && page.next_cursor ? page.next_cursor : undefined;
}
