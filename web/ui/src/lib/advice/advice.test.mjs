import assert from 'node:assert/strict';
import { mkdtempSync, readdirSync, readFileSync, writeFileSync, rmSync } from 'node:fs';
import { join } from 'node:path';
import test from 'node:test';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { compile } from 'svelte/compiler';
import { render } from 'svelte/server';
import {
	effectOf,
	emptyPushForm,
	ENABLE_SNIPPET,
	hasRates,
	htmlText,
	maxTtlMinutes,
	costKind,
	parseError,
	postureState,
	previewText,
	pushBody,
	timeLeft,
	validatePush,
	visibleText
} from './logic.ts';
import { adviceWarnings, coveredShare, readAdviceRun } from '../results/advice-report.ts';

const hostile = [
	'<script>alert(1)</script>',
	'<img src=x onerror=alert(1)>',
	'[click](javascript:alert(1)) **bold** https://evil.example',
	'safe \u202Eevil\u202C \u2066x\u2069 zero\u200Bwidth'
];

// compile the component for the server, inside the UI tree so that it finds svelte
async function renderUntrusted(text, limit) {
	const here = fileURLToPath(new URL('.', import.meta.url));
	const dir = mkdtempSync(join(here, '.tmp-ssr-'));
	try {
		const source = readFileSync(join(here, 'Untrusted.svelte'), 'utf8');
		const { js } = compile(source, { generate: 'server', css: 'external', filename: 'U.svelte' });
		const file = join(dir, 'u.mjs');
		writeFileSync(file, js.code.replace("'./logic'", "'../logic.ts'"));
		const component = (await import(pathToFileURL(file).href)).default;
		return render(component, { props: { text, limit, more: 'more', less: 'less', block: true } })
			.body;
	} finally {
		rmSync(dir, { recursive: true, force: true });
	}
}

test('hostile model text is rendered as text, isolated, with direction controls made visible', async () => {
	for (const text of hostile) {
		const html = await renderUntrusted(text, 500);
		assert.ok(html.includes('<bdi>'), html);
		assert.ok(!/<script|<img|<a[\s>]|<strong|<em>/i.test(html), html);
		assert.ok(!/[\u200B\u202A-\u202E\u2066-\u2069]/.test(html), html);
	}
	assert.equal(visibleText('a\u202Eb\nc'), 'a⟨U+202E⟩b\nc');
});

test('long text is bounded until expanded', async () => {
	const html = await renderUntrusted('x'.repeat(5000), 50);
	assert.ok(html.length < 1000);
	assert.match(html, /aria-expanded="false"/);
	assert.deepEqual(previewText('😀'.repeat(5), 3), { text: '😀😀😀', cut: true });
	assert.deepEqual(previewText('abc', 3), { text: 'abc', cut: false });
});

test('no advice file renders markup or markdown', () => {
	for (const dir of ['.', '../../routes/dash/advice']) {
		const base = new URL(dir + '/', import.meta.url);
		for (const name of readdirSync(base).filter((n) => n.endsWith('.svelte'))) {
			const source = readFileSync(new URL(name, base), 'utf8');
			assert.ok(!/\{@html|marked|markdown/i.test(source), name);
		}
	}
});

test('confirm dialog values are escaped', () => {
	assert.equal(htmlText('<b "x">'), '<bdi>&#60;b &#34;x&#34;&#62;</bdi>');
});

test('posture time and effect rules', () => {
	assert.equal(timeLeft(3_700_000, 0), '1h 1m');
	assert.equal(timeLeft(1000, 2000), '');
	assert.equal(postureState({ state: 'active', expires_at_ms: 5 }, 6), 'expired');
	assert.equal(postureState({ state: 'not_yet_visible' }, 6), 'not_yet_visible');
	assert.equal(effectOf({ hypothetical: true, effect: 'blocked' }), 'not_enforced');
	assert.equal(effectOf({ hypothetical: false, effect: 'reduced' }), 'reduced');
	assert.equal(effectOf({ hypothetical: false, effect: '' }), 'none');
	assert.equal(hasRates({}), false);
	assert.equal(hasRates({ hit_rate: 0, brier: 0 }), true);
});

test('push form mirrors the server bounds and derives the sides from the action', () => {
	const form = {
		...emptyPushForm(),
		policy: 'trend',
		reason: 'why',
		action: 'long_only',
		ratio: '0.5'
	};
	assert.deepEqual(validatePush(form), {});
	assert.deepEqual(pushBody(form), {
		policy: 'trend',
		instrument: '*',
		answer: {
			action: 'long_only',
			allow_long: true,
			allow_short: false,
			ratio: 0.5,
			confidence: 0.5,
			reason: 'why'
		},
		ttl_ms: 3_600_000
	});
	assert.deepEqual(
		validatePush({
			...form,
			policy: ' ',
			ratio: '2',
			confidence: '',
			reason: 'a\u202Eb',
			ttlMinutes: '1441'
		}),
		{ policy: 'required', ratio: 'range', confidence: 'range', reason: 'text', ttlMinutes: 'ttl' }
	);
	assert.equal(validatePush({ ...form, reason: 'x'.repeat(301) }).reason, 'text');
});

test('the pushed validity is bounded by the posture.ttl the robot reports', () => {
	const form = { ...emptyPushForm(), policy: 'trend', reason: 'calm' };
	assert.equal(maxTtlMinutes(7_200_000), 120);
	assert.equal(maxTtlMinutes(undefined), 1440);
	assert.equal(validatePush({ ...form, ttlMinutes: '120' }, 7_200_000).ttlMinutes, undefined);
	assert.equal(validatePush({ ...form, ttlMinutes: '121' }, 7_200_000).ttlMinutes, 'ttl');
	assert.equal(validatePush({ ...form, ttlMinutes: '121' }).ttlMinutes, undefined);
});

test('a failed question reads as code and text, or as a bare code', () => {
	const text = 'llm_models entry advisor: openai API status 401: the api_key was rejected';
	assert.deepEqual(parseError(`unauthorized: ${text}`), {
		code: 'unauthorized',
		text,
		entry: 'advisor'
	});
	assert.deepEqual(parseError('timeout'), { code: 'timeout', text: '', entry: '' });
	assert.deepEqual(parseError('something odd: happened'), {
		code: '',
		text: 'something odd: happened',
		entry: ''
	});
});

test('a total says how much of it is an estimate', () => {
	assert.equal(costKind(0.4, undefined), 'known');
	assert.equal(costKind(0.4, 0.1), 'mixed');
	assert.equal(costKind(0.4, 0.4), 'estimated');
});

test('enable snippet starts in shadow mode on dry_run', () => {
	assert.match(ENABLE_SNIPPET, /env: dry_run/);
	assert.match(ENABLE_SNIPPET, /mode: shadow/);
	assert.match(ENABLE_SNIPPET, /\$\{ADVISOR_API_KEY\}/);
});

test('replay report reading', () => {
	assert.equal(readAdviceRun(undefined), null);
	assert.equal(readAdviceRun({ mode: 'replay' }), null);
	const run = readAdviceRun({
		mode: 'replay',
		entries: {},
		recorded_ms: [0, 100],
		covered_ms: [
			[0, 25],
			[50, 75]
		]
	});
	assert.equal(coveredShare(run), 0.5);
	assert.deepEqual(run.models, []);
	assert.deepEqual(
		adviceWarnings([{ code: 'REJECT_HEAVY' }, { code: 'ADVICE_REPLAY_GAPS' }]).map((w) => w.code),
		['ADVICE_REPLAY_GAPS']
	);
	assert.deepEqual(adviceWarnings(undefined), []);
});
