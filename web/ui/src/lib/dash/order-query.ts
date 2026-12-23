export type OrderQuery = Record<string, string | number | undefined>;

/**
 * The request for one page of the keyset-paged order list. Page 1 applies the filter form as it stands; later
 * pages reuse the filters the listed pages were loaded with, because their cursors belong to that query (the form
 * may have been edited without being submitted).
 */
export function orderPageQuery(
	applied: OrderQuery | undefined,
	draft: OrderQuery,
	page: number,
	limit: number,
	cursor: string
): OrderQuery {
	return { ...(page > 1 && applied ? applied : draft), limit, cursor: cursor || undefined };
}

/**
 * Whether a dashboard event run has to query the order list. The first run of a subscription only replaces a load
 * the page has not issued itself (a deep link or the first page is usually already on the way).
 */
export function needsOrderRefresh(firstRun: boolean, loadIssued: boolean): boolean {
	return !firstRun || !loadIssued;
}
