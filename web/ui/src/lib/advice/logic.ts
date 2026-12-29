// Pure rules of the "AI decisions" page. Every string that a model or a caller wrote is untrusted and is only
// ever handed to the page as text. No $lib imports, so node --test can load this file.

import type {
	LiveGetAdviceStatusOutput,
	LiveListAdviceOutput,
	LivePushAdvicePostureInput,
	LiveScoreAdviceOutput
} from '../api.gen';

export type AdviceStatus = LiveGetAdviceStatusOutput;
export type Posture = NonNullable<AdviceStatus['postures']>[number];
export type Decision = NonNullable<LiveListAdviceOutput['items']>[number];
export type ScoreGroup = NonNullable<LiveScoreAdviceOutput['groups']>[number];
export type ScoreReply = LiveScoreAdviceOutput;
export type ReviewCoverage = NonNullable<LiveScoreAdviceOutput['coverage']>[number];
export type ReviewTrigger = NonNullable<NonNullable<ScoreGroup['review']>['triggers']>[number];

export const KINDS = ['posture', 'entry_review', 'exit_review', 'entry_proposal'] as const;
export const STATUSES = [
	'pending',
	'ok',
	'timeout',
	'invalid',
	'refused',
	'error',
	'over_budget',
	'stale',
	'expired',
	'abandoned',
	'miss'
] as const;
export const ACTIONS = ['normal', 'reduce', 'long_only', 'short_only', 'no_new'] as const;
export type PostureAction = (typeof ACTIONS)[number];

export const ENABLE_SNIPPET = `name: my-bot   # required by mode paper, different for every bot
env: dry_run
llm_models:
  advisor:
    name: your-model-id
    api_key: \${ADVISOR_API_KEY}
    base_url: https://your-provider/v1
ai_advice:
  mode: shadow   # records only; orders are those of mode off
  model: advisor
  posture:
    every: 1h
    ttl: 2h
`;

// Line breaks and tabs stay; every other control, direction, zero width and tag character is shown as its code.
const INVISIBLE = /(?![\n\t])[\p{Cc}\p{Cf}\p{Zl}\p{Zp}\u{E0000}-\u{E0FFF}]/gu;

export function visibleText(text: string): string {
	return text.replace(
		INVISIBLE,
		(c) => `⟨U+${c.codePointAt(0)!.toString(16).toUpperCase().padStart(4, '0')}⟩`
	);
}

/** The first `limit` characters of a text and whether something was cut. */
export function previewText(text: string, limit: number): { text: string; cut: boolean } {
	const chars = Array.from(text.slice(0, limit * 2 + 2));
	if (chars.length <= limit && text.length <= limit * 2 + 2) return { text, cut: false };
	return { text: chars.slice(0, limit).join(''), cut: true };
}

export function timeLeft(expiresMs: number | undefined, nowMs: number): string {
	const secs = Math.floor(((expiresMs ?? 0) - nowMs) / 1000);
	if (secs <= 0) return '';
	if (secs < 60) return `${secs}s`;
	const h = Math.floor(secs / 3600);
	const min = Math.floor((secs % 3600) / 60);
	return h ? `${h}h ${min}m` : `${min}m`;
}

/** last_error is "<code>: <text>" with a stable code, or a bare code; entry is the llm_models entry it names. */
export function parseError(error: string): { code: string; text: string; entry: string } {
	const found = /^([a-z_]+)(?:: ([\s\S]*))?$/.exec(error);
	const text = found ? (found[2] ?? '') : error;
	return {
		code: found?.[1] ?? '',
		text,
		entry: /^llm_models entry ([^:]+):/.exec(text)?.[1] ?? ''
	};
}

/** Whether a total in USD is reported cost, partly or wholly an estimate. */
export function costKind(
	usd: number,
	estimated: number | undefined
): 'known' | 'mixed' | 'estimated' {
	if (!estimated) return 'known';
	// the two sums are added up separately, so compare with room for rounding
	return estimated >= usd - 1e-9 ? 'estimated' : 'mixed';
}

/** A configured length of time, such as 1h 30m. */
export function duration(ms: number): string {
	return timeLeft(ms, 0);
}

/** A posture's state as of now: an active one past its expiry is shown as expired. */
export function postureState(p: Posture, nowMs: number): string {
	return p.state === 'active' && (p.expires_at_ms ?? 0) <= nowMs ? 'expired' : p.state;
}

export type Effect =
	| 'not_enforced'
	| 'passed'
	| 'reduced'
	| 'blocked'
	| 'exited'
	| 'stop_moved'
	| 'stop_held'
	| 'dropped'
	| 'none';

/** What a decision did to trading. A shadow decision was never applied, whatever it says. */
export function effectOf(d: Pick<Decision, 'hypothetical' | 'effect'>): Effect {
	if (d.hypothetical) return 'not_enforced';
	const known = ['passed', 'reduced', 'blocked', 'exited', 'stop_moved', 'stop_held', 'dropped'];
	return known.includes(d.effect) ? (d.effect as Effect) : 'none';
}

/** Rates exist only when the server sends them; they are never computed here. */
export function hasRates(section: { hit_rate?: number | null; brier?: number | null }): boolean {
	return section.hit_rate != null && section.brier != null;
}

export interface PushForm {
	policy: string;
	instrument: string;
	action: PostureAction;
	ratio: string;
	confidence: string;
	reason: string;
	ttlMinutes: string;
	model: string;
	sourceRef: string;
}

export function emptyPushForm(): PushForm {
	return {
		policy: '',
		instrument: '*',
		action: 'no_new',
		ratio: '0',
		confidence: '0.5',
		reason: '',
		ttlMinutes: '60',
		model: '',
		sourceRef: ''
	};
}

export function allowedSides(action: PostureAction) {
	return {
		long: action !== 'short_only' && action !== 'no_new',
		short: action !== 'long_only' && action !== 'no_new'
	};
}

export type PushError = 'required' | 'text' | 'range' | 'ttl';
export type PushErrors = Partial<Record<keyof PushForm, PushError>>;

const MAX_TTL_MINUTES = 24 * 60;
const bytes = (s: string) => new TextEncoder().encode(s).length;
const plain = (s: string, limit: number) =>
	bytes(s) <= limit && !new RegExp(INVISIBLE.source + '|[\\n\\t]', 'u').test(s);
const unit = (s: string) => s.trim() !== '' && Number(s) >= 0 && Number(s) <= 1;

/** The longest validity the form accepts: the robot's posture.ttl when its status reports it. */
export function maxTtlMinutes(ttlMs: number | undefined): number {
	return ttlMs ? Math.min(ttlMs / 60_000, MAX_TTL_MINUTES) : MAX_TTL_MINUTES;
}

/** Mirrors the server's bounds; the server decides, also about the robot's own posture.ttl. */
export function validatePush(f: PushForm, ttlMs?: number): PushErrors {
	const errors: PushErrors = {};
	for (const [key, limit] of [
		['policy', 128],
		['instrument', 128]
	] as const) {
		if (!f[key].trim()) errors[key] = 'required';
		else if (!plain(f[key].trim(), limit)) errors[key] = 'text';
	}
	if (!plain(f.model, 200)) errors.model = 'text';
	if (!plain(f.sourceRef, 256)) errors.sourceRef = 'text';
	if (!f.reason.trim()) errors.reason = 'required';
	else if (Array.from(f.reason.trim()).length > 300 || !plain(f.reason.trim(), 1200))
		errors.reason = 'text';
	if (!unit(f.ratio)) errors.ratio = 'range';
	if (!unit(f.confidence)) errors.confidence = 'range';
	const ttl = Number(f.ttlMinutes);
	if (!(ttl > 0 && ttl <= maxTtlMinutes(ttlMs))) errors.ttlMinutes = 'ttl';
	return errors;
}

export function pushBody(f: PushForm): LivePushAdvicePostureInput {
	const sides = allowedSides(f.action);
	return {
		policy: f.policy.trim(),
		instrument: f.instrument.trim(),
		answer: {
			action: f.action,
			allow_long: sides.long,
			allow_short: sides.short,
			ratio: Number(f.ratio),
			confidence: Number(f.confidence),
			reason: f.reason.trim()
		},
		ttl_ms: Math.round(Number(f.ttlMinutes) * 60_000),
		...(f.model.trim() ? { model: f.model.trim() } : {}),
		...(f.sourceRef.trim() ? { source_ref: f.sourceRef.trim() } : {})
	} as LivePushAdvicePostureInput;
}

/** The confirm dialog renders HTML, so every value put into its text is escaped and shown in isolation. */
export function htmlText(value: string): string {
	const text = visibleText(value).replace(/[&<>"']/g, (c) => `&#${c.charCodeAt(0)};`);
	return `<bdi>${text}</bdi>`;
}
