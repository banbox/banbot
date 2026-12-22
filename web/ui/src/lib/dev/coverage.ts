/** A coverage row is one (sid, table, timeframe) either with data or with a confirmed gap. */
export function rangeKey(row: {
	sid: number;
	table: string;
	timeframe: string;
	has_data: boolean;
	start_ms: number;
}): string {
	return `${row.sid}:${row.table}:${row.timeframe}:${row.has_data}:${row.start_ms}`;
}
