/** Which time range the chart loads for the text in the date inputs, and when typing may trigger it. */

const DAY_MS = 86_400_000;
const DATE_ONLY = /^\d{4}([-/]?)\d{2}\1\d{2}$/;

export type RangeError = 'invalid' | 'reversed';

export type RangeResult =
	| {
			ok: true;
			start: number;
			end: number;
			/** the range exceeded maxBars and `end` was pulled in */
			cut: boolean;
			/** both inputs are empty: the newest bars, which may be extended by scrolling back */
			latest: boolean;
	  }
	| { ok: false; error: RangeError };

export type RangeInput = {
	startText: string;
	endText: string;
	now: number;
	tfMs: number;
	maxBars: number;
	/** returns NaN for text that is not a complete time */
	parse: (text: string) => number;
	defaultStart: (end: number) => number;
};

/**
 * An empty end means "up to now", and so does today's date (or a later one); an empty start means
 * the default number of bars before the end.
 */
export function resolveRange(input: RangeInput): RangeResult {
	const startText = input.startText.trim();
	const endText = input.endText.trim();
	let end = input.now;
	if (endText) {
		end = input.parse(endText);
		if (!Number.isFinite(end) || end <= 0) return { ok: false, error: 'invalid' };
		if (end > input.now || (DATE_ONLY.test(endText) && end + DAY_MS > input.now)) end = input.now;
	}
	let start: number;
	if (startText) {
		start = input.parse(startText);
		if (!Number.isFinite(start) || start <= 0) return { ok: false, error: 'invalid' };
	} else {
		start = input.defaultStart(end);
	}
	if (start >= end) return { ok: false, error: 'reversed' };
	const limit = start + input.tfMs * input.maxBars;
	const cut = end > limit;
	return { ok: true, start, end: cut ? limit : end, cut, latest: !startText && !endText };
}

/**
 * Whether the text of a date input may be acted on while the user is still typing: empty, or a date
 * with a four-digit year. Shorter forms (YYMMDD, MMDD) are prefixes of a full date and wait for
 * the input to be committed.
 */
export function settledDate(text: string): boolean {
	const value = text.trim();
	return value === '' || /^\d{4}([-/]?)\d{2}\1\d{2}($|\D|\d{4}|\d{6})/.test(value);
}
