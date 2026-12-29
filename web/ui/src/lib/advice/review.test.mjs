import assert from 'node:assert/strict';
import test, { after } from 'node:test';
import { loadComponents, settle } from './mount-helper.mjs';

const usage = { calls: 2, known: true, tokens: 10, usd: 0.5 };
const hostile = '<img src=x onerror=alert(1)> \u202Eevil';
const review = (extra = {}) => ({
	entries: true,
	positions: true,
	hypothetical: true,
	usage,
	shared_usage: usage,
	limits: { calls_per_day: 150, tokens_per_day: 400000, usd_per_day: 4 },
	eligible: 3,
	asked: 3,
	reviewed: 2,
	failed: 1,
	skipped: {},
	...extra
});
const group = (prompt_id, extra = {}, reviewExtra = {}) => ({
	model: hostile,
	prompt_id,
	prompt_version: 'v1',
	decisions: 40,
	entries: 40,
	unlinked: 0,
	not_closed: 0,
	refused_after_gate: 0,
	unscored: 0,
	if_enforced: { samples: 40, judged: 4, would_block: 1, would_scale: 0, ...extra },
	review: {
		before_fill: 5,
		after_fill: 2,
		would_tighten: 0,
		would_reduce: 0,
		would_exit: 1,
		repeated: 0,
		...reviewExtra
	}
});
const trigger = (name, extra = {}) => ({ trigger: name, samples: 8, judged: 6, ...extra });
const rated = {
	samples: 40,
	judged: 35,
	mean_profit_rate_diff: 0.012,
	hit_rate: 0.6,
	brier: 0.21,
	buckets: [{ low: 0.5, high: 0.6, count: 35, hits: 21, mean_confidence: 0.55, hit_rate: 0.6 }]
};

let lib;
const closers = [];
after(() => Promise.all(closers.splice(0).map((close) => close())));

async function show(props) {
	lib ??= await loadComponents(['ReviewPanel']);
	const target = document.body.appendChild(document.createElement('div'));
	const component = lib.mount(lib.ReviewPanel, {
		target,
		props: { status: {}, groups: [], min: 30, ...props }
	});
	closers.push(async () => {
		await lib.unmount(component);
		target.remove();
	});
	await settle();
	assert.equal(target.querySelector('img'), null);
	assert.ok(!target.textContent.includes('\u202E'));
	return target;
}
const text = (node) => node.textContent.replace(/\s+/g, ' ');

test('off, and a review that could not start', async () => {
	assert.match(text(await show({})), /Review of single orders is off/);
	const view = await show({ status: { review: review({ unavailable: hostile }) } });
	assert.match(text(view), /Review could not start; postures are unaffected/);
	assert.match(text(view), /<img src=x/);
	assert.doesNotMatch(text(view), /Review of single orders is on/);
});

test('the USD limit that applies, or that there is none', async () => {
	const priced = text(await show({ status: { review: review() } }));
	assert.match(priced, /limit \$4/);
	assert.doesNotMatch(priced, /No USD limit/);
	const limits = { calls_per_day: 150, tokens_per_day: 400000, usd_per_day: 0 };
	const free = await show({ status: { review: review({ limits }) } });
	assert.match(text(free), /limit none/);
	assert.match(text(free), /No USD limit applies/);
});

test('coverage per kind', async () => {
	const view = await show({
		coverage: [
			{ kind: 'entry_review', asked: 9, answered: 6, timeout: 2, failed: 1, skipped: {} },
			{
				kind: 'exit_review',
				asked: 4,
				answered: 4,
				timeout: 0,
				failed: 0,
				skipped: { rate: 3, budget: 2 }
			}
		]
	});
	const cells = (kind) =>
		[...view.querySelectorAll(`tr[data-kind=${kind}] td`)].map((c) => text(c).trim());
	assert.deepEqual(cells('entry_review'), ['9', '6', '2', '1', '0']);
	assert.equal(cells('exit_review')[4].split(' ')[0], '5');
	assert.match(cells('exit_review')[4], /Asked too recently or too often: 3.*Budget used up: 2/);
});

test('exit reviews are shown per trigger and never pooled', async () => {
	// pooled figures, should a server send them, are not shown
	const view = await show({
		groups: [
			group(
				'exit_review',
				{ hit_rate: 0.99, brier: 0.01, mean_profit_rate_diff: 0.5 },
				{ triggers: [trigger('adverse'), trigger('cadence', rated)], repeated: 2 }
			)
		]
	});
	const adverse = text(view.querySelector('[data-trigger=adverse]'));
	const cadence = text(view.querySelector('[data-trigger=cadence]'));
	assert.match(adverse, /losing positions only/);
	assert.match(adverse, /8 samples · 6 judged/);
	assert.match(adverse, /Not enough samples \(fewer than 30\)/);
	assert.match(adverse, /not enough samples for rates/);
	assert.doesNotMatch(adverse, /Hit rate 60/);
	assert.match(cadence, /Hit rate 60(\.0)?% · Brier 0\.21/);
	assert.match(cadence, /35 judged, hit rate 60%, mean confidence 55%/);
	assert.doesNotMatch(text(view), /99(\.0)?%|50(\.00)?% ?\)/);
	assert.match(text(view), /not counted: 2/);
});

test('exit reviews with nothing to judge', async () => {
	const view = await show({ groups: [group('exit_review')] });
	assert.match(text(view), /No reduction or exit to judge yet/);
});

test('entry reviews: wording, late answers, rates only when sent', async () => {
	const few = text(await show({ groups: [group('entry_review')] }));
	assert.match(few, /reviews enforce nothing/);
	assert.match(few, /only when the order lost/);
	assert.match(few, /leaving at the quoted price would have beaten the real exit/);
	assert.match(few, /not evidence of future benefit/);
	assert.match(few, /Answered before the fill: 5 · after the fill \(unscored\): 2/);
	assert.match(few, /not enough samples for rates/);
	const many = text(await show({ groups: [group('entry_review', rated)] }));
	assert.match(many, /Hit rate 60(\.0)?%/);
});

test('review.apply says what it changes and counts it', async () => {
	const applying = review({
		hypothetical: false,
		apply: 'paper',
		applied: { veto: 2, stop: 1 },
		dropped: { opted_out: 3, new_reason: 1 }
	});
	const view = text(
		await show({
			status: { review: applying },
			groups: [group('entry_review', {}, { applied: 4, altered: 1 })]
		})
	);
	assert.match(view, /answers change paper orders/);
	assert.match(view, /strategy's own exits come first/);
	assert.match(view, /Entry cancelled: 2/);
	assert.match(view, /Stop tightened: 1/);
	assert.match(view, /Strategy opted out: 3/);
	assert.match(view, /new_reason: 1/);
	assert.match(view, /4 reviews changed an order and are not scored/);
	assert.doesNotMatch(view, /reviews enforce nothing|nothing is enforced/);
	const shadow = text(await show({ status: { review: review({ apply: 'shadow' }) } }));
	assert.match(shadow, /no order changes/);
	assert.match(shadow, /would have run/);
	assert.match(shadow, /None yet/);
});
