// Result protocol shared by script output and assistant tools:
// {markers, overlays, series, symbols, table} or [{kind, ...}] entries.
// Display only. Parsing is defensive because results come from model-written scripts.

export type SymbolRow = { exchange?: string; market?: string; ticker: string; score?: number };
export type TableView = { title?: string; columns: string[]; rows: string[][]; more: number };
export type ResultView = {
	markers: unknown[];
	overlays: unknown[];
	series: unknown[];
	symbols: SymbolRow[];
	tables: TableView[];
};

const MAX_AGENT_ITEMS = 500; // keep in sync with kline/agentui.ts
export const MAX_TABLE_ROWS = 50;
export const MAX_TABLE_COLS = 12;
const MAX_SYMBOLS = 500;

function finite(value: unknown): number | undefined {
	const n = typeof value === 'string' && value.trim() !== '' ? Number(value) : value;
	return typeof n === 'number' && Number.isFinite(n) ? n : undefined;
}
const isObject = (v: unknown): v is Record<string, unknown> =>
	!!v && typeof v === 'object' && !Array.isArray(v);
const list = (v: unknown) => (Array.isArray(v) ? v.slice(0, MAX_AGENT_ITEMS) : []);

function cell(v: unknown): string {
	if (v === null || v === undefined) return '';
	if (typeof v === 'object') return JSON.stringify(v).slice(0, 80);
	return String(v).slice(0, 80);
}

export function parseTable(value: unknown): TableView | undefined {
	if (!isObject(value) || !Array.isArray(value.rows)) return undefined;
	const rows = value.rows;
	let columns: string[] = Array.isArray(value.columns) ? value.columns.map(cell) : [];
	const objectRows = rows.length > 0 && isObject(rows[0]);
	if (!columns.length && objectRows) columns = Object.keys(rows[0] as object);
	if (!columns.length && !objectRows && Array.isArray(rows[0]))
		columns = rows[0].map((_, i) => String(i + 1));
	columns = columns.slice(0, MAX_TABLE_COLS);
	if (!columns.length) return undefined;
	const body = rows
		.slice(0, MAX_TABLE_ROWS)
		.map((row) =>
			isObject(row)
				? columns.map((c) => cell(row[c]))
				: Array.isArray(row)
					? columns.map((_, i) => cell(row[i]))
					: []
		);
	return {
		title: typeof value.title === 'string' ? value.title.slice(0, 80) : undefined,
		columns,
		rows: body,
		more: Math.max(rows.length - body.length, 0)
	};
}

export function parseSymbols(value: unknown): SymbolRow[] {
	const out: SymbolRow[] = [];
	for (const item of Array.isArray(value) ? value.slice(0, MAX_SYMBOLS) : []) {
		if (typeof item === 'string' && item) out.push({ ticker: item.slice(0, 100) });
		else if (isObject(item)) {
			const ticker = item.ticker ?? item.symbol;
			if (typeof ticker !== 'string' || !ticker) continue;
			out.push({
				ticker: ticker.slice(0, 100),
				exchange: typeof item.exchange === 'string' ? item.exchange : undefined,
				market: typeof item.market === 'string' ? item.market : undefined,
				score: finite(item.score ?? item.value)
			});
		}
	}
	return out;
}

function absorb(view: ResultView, node: unknown): boolean {
	let found = false;
	if (Array.isArray(node)) {
		for (const entry of node.slice(0, 20))
			if (isObject(entry) && typeof entry.kind === 'string') found = absorb(view, entry) || found;
		return found;
	}
	if (!isObject(node)) return false;
	if (typeof node.kind === 'string') {
		const items = node.items ?? node.data ?? node[node.kind] ?? node[node.kind + 's'];
		switch (node.kind) {
			case 'markers':
				view.markers.push(...list(items));
				return true;
			case 'overlay':
			case 'overlays':
				view.overlays.push(...list(items));
				return true;
			case 'series':
				view.series.push(...list(items));
				return true;
			case 'symbols':
				view.symbols.push(...parseSymbols(items));
				return true;
			case 'table': {
				const t = parseTable(node.table ?? node);
				if (t) view.tables.push(t);
				return !!t;
			}
		}
		return false;
	}
	if (Array.isArray(node.markers)) {
		view.markers.push(...list(node.markers));
		found = true;
	}
	if (Array.isArray(node.overlays)) {
		view.overlays.push(...list(node.overlays));
		found = true;
	}
	if (Array.isArray(node.series)) {
		view.series.push(...list(node.series));
		found = true;
	}
	if (Array.isArray(node.symbols)) {
		view.symbols.push(...parseSymbols(node.symbols));
		found = true;
	}
	if (node.table !== undefined) {
		const t = parseTable(node.table);
		if (t) {
			view.tables.push(t);
			found = true;
		}
	}
	return found;
}

/** Looks for the protocol in a tool result's data, data.output, data.result and data.ui_result. */
export function parseResultView(data: unknown): ResultView | undefined {
	const view: ResultView = { markers: [], overlays: [], series: [], symbols: [], tables: [] };
	const roots: unknown[] = [data];
	if (isObject(data)) roots.push(data.output, data.result, data.ui_result);
	let found = false;
	for (const root of roots) found = absorb(view, root) || found;
	return found ? view : undefined;
}

export const hasChartContent = (v: ResultView) =>
	v.markers.length + v.overlays.length + v.series.length > 0;

/**
 * Output of a script run. Slots return {columns, rows, series, symbols, markers, overlays, notes}:
 * columns and rows sit at the top level, not under `table`. Tool results never get this reading.
 */
export function parseScriptOutput(output: unknown): ResultView | undefined {
	const view = parseResultView(output) ?? {
		markers: [],
		overlays: [],
		series: [],
		symbols: [],
		tables: []
	};
	let found =
		view.markers.length +
			view.overlays.length +
			view.series.length +
			view.symbols.length +
			view.tables.length >
		0;
	if (isObject(output) && output.table === undefined && Array.isArray(output.rows)) {
		const table = parseTable(output);
		if (table) {
			view.tables.unshift(table);
			found = true;
		}
	}
	return found ? view : undefined;
}

/** Notes of a script output as plain lines. */
export function scriptNotes(output: unknown): string[] {
	if (!isObject(output)) return [];
	const notes =
		typeof output.notes === 'string'
			? [output.notes]
			: Array.isArray(output.notes)
				? output.notes
				: [];
	return notes
		.filter((n): n is string => typeof n === 'string' && n.trim() !== '')
		.slice(0, 20)
		.map((n) => n.slice(0, 400));
}
