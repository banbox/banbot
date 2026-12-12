// Bounded page selection and draft reports for the assistant context. The
// backend validates the same shapes; reporting only what fits keeps a long
// editor buffer from invalidating the whole chat request.

export const SELECTION_KINDS = [
	'opt_trial',
	'factor_draft',
	'order',
	'approval',
	'compare_batch',
	'data_source',
	'symbol',
	'bt_task',
	'bt_draft'
] as const;
export const DRAFT_KINDS = ['backtest_yaml', 'optimize', 'factor', 'deploy'] as const;
export const MAX_SELECTION_ID = 128;
export const MAX_DRAFT_SUMMARY = 2000;

export type PageSelection = { kind: (typeof SELECTION_KINDS)[number]; id: string };
export type PageDraft = { kind: (typeof DRAFT_KINDS)[number]; summary?: string };

const idPattern = /^[A-Za-z0-9_.:/@,+-]{1,128}$/;

/** A selection the backend accepts, or undefined. */
export function pageSelection(kind: PageSelection['kind'], id: unknown): PageSelection | undefined {
	const text = typeof id === 'number' && Number.isSafeInteger(id) ? String(id) : id;
	if (
		typeof text !== 'string' ||
		!(SELECTION_KINDS as readonly string[]).includes(kind) ||
		!idPattern.test(text)
	)
		return undefined;
	return { kind, id: text };
}

/** A draft report whose summary is cut to the limit; surrogate pairs stay whole. */
export function pageDraft(kind: PageDraft['kind'], text: string): PageDraft | undefined {
	if (!(DRAFT_KINDS as readonly string[]).includes(kind) || !text.trim()) return undefined;
	const encoder = new TextEncoder();
	let summary = text.trim();
	if (encoder.encode(summary).length > MAX_DRAFT_SUMMARY) {
		let end = Math.min(summary.length, MAX_DRAFT_SUMMARY);
		while (end > 0 && encoder.encode(summary.slice(0, end)).length > MAX_DRAFT_SUMMARY) end--;
		summary = summary.slice(0, end);
		const last = summary.charCodeAt(summary.length - 1);
		if (last >= 0xd800 && last <= 0xdbff) summary = summary.slice(0, -1);
	}
	return { kind, summary };
}
