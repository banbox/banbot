/** Feed ages of the account, as `feed` of GET /exec_status reports them. */
export type FeedStatus = {
	now_ms: number;
	start_ms?: number;
	last_bar_ms?: number;
	last_bar_age_ms?: number;
	expected_bar_ms?: number;
	heartbeat_ms?: number;
	heartbeat_age_ms?: number;
	min_timeframe_ms?: number;
	pair?: string;
};

/** Data is stale when the newest closed bar is older than this many of the smallest job timeframe. */
export const STALE_BARS = 3;

/**
 * The stale data warning of a running bot, or null. The age of a bar counts from the next bar its calendar
 * expects (its close around the clock), so closed market time does not count. Without any bar the bot's start
 * is used.
 */
export function feedStale(
	feed?: FeedStatus | null
): { ageMs: number; tfMs: number; noBar: boolean; pair: string } | null {
	const tfMs = feed?.min_timeframe_ms ?? 0;
	if (!feed || tfMs <= 0) return null;
	const noBar = !feed.last_bar_ms;
	const since = noBar ? feed.start_ms : (feed.expected_bar_ms ?? feed.last_bar_ms);
	if (!since || feed.now_ms - since <= STALE_BARS * tfMs) return null;
	const ageMs = feed.now_ms - (noBar ? since : feed.last_bar_ms!);
	return { ageMs, tfMs, noBar, pair: feed.pair ?? '' };
}
