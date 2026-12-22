import assert from 'node:assert/strict';
import test from 'node:test';
import { diffLines, changedLines, collapseDiff } from './diff.ts';
import {
	slotKey,
	capTags,
	canTrade,
	scriptState,
	hasNewerVersion,
	sortVersions,
	latestRuns,
	runBrief,
	relativeTime,
	explainDecision,
	reasonKey,
	hintKey,
	errorView,
	failureKey,
	pendingFor,
	rollbackNote,
	reasonKeyOfCode,
	hintKeyOfCode
} from './present.ts';

test('slots map to known keys and unknown slots stay visible as other', () => {
	assert.equal(slotKey('entry_filter'), 'entry_filter');
	assert.equal(slotKey('research'), 'research');
	assert.equal(slotKey('mystery'), 'other');
	assert.equal(slotKey(undefined), 'other');
});

test('capability tags put trade and net first and flag them', () => {
	const tags = capTags(['kv', 'data.read', 'trade', 'notify', 'trade', 'net']);
	assert.deepEqual(
		tags.map((t) => t.cap),
		['trade', 'net', 'notify', 'data.read', 'kv']
	);
	assert.deepEqual(
		tags.filter((t) => t.warn).map((t) => t.cap),
		['trade', 'net']
	);
	assert.deepEqual(capTags(undefined), []);
	assert.deepEqual(
		capTags(['zzz', 'ui']).map((t) => t.cap),
		['ui', 'zzz']
	);
	assert.equal(canTrade(['query', 'trade']), true);
	assert.equal(canTrade(['query']), false);
});

test('script state prefers a failing last run, then rollback, then on/off', () => {
	const base = { name: 'a', version: 3 };
	assert.equal(scriptState({ ...base }), 'inactive');
	assert.equal(scriptState({ ...base, active: { version: 3 } }), 'active');
	assert.equal(
		scriptState({ ...base, active: { version: 2 }, auto_rolled_back: true }),
		'rolled_back'
	);
	assert.equal(
		scriptState({
			...base,
			active: { version: 3 },
			auto_rolled_back: true,
			last_run: { ok: false }
		}),
		'error'
	);
	assert.equal(scriptState({ ...base, active: { version: 3 }, last_run: { ok: true } }), 'active');
	assert.equal(
		scriptState({ ...base, active: { version: 1 }, last_run: { ok: false, version: 3 } }),
		'active'
	);
	assert.equal(hasNewerVersion({ ...base, active: { version: 2 } }), true);
	assert.equal(hasNewerVersion({ ...base, active: { version: 3 } }), false);
	assert.equal(hasNewerVersion({ ...base }), false);
});

test('versions are ordered oldest first whatever the server sends', () => {
	assert.deepEqual(
		sortVersions([{ version: 3 }, { version: 1 }, { version: 2 }]).map((v) => v.version),
		[1, 2, 3]
	);
});

test('run summaries pick the newest run per script and compact the text', () => {
	const map = latestRuns([
		{ name: 'a', time_ms: 5, ok: true },
		{ name: 'a', time_ms: 9, ok: false },
		{ name: 'b', time_ms: 1 },
		{ time_ms: 99 }
	]);
	assert.equal(map.get('a').time_ms, 9);
	assert.equal(map.size, 2);
	assert.equal(
		runBrief({ ok: false, error_kind: 'runtime', error: 'x is\nnot defined' }),
		'runtime: x is not defined'
	);
	assert.equal(runBrief({ ok: true, output: '{"rows": [1,\n2]}' }), '{"rows": [1, 2]}');
	assert.equal(runBrief({ ok: true, output: 'y'.repeat(100) }, 10).length, 10);
	assert.equal(runBrief(null), '');
});

test('relative time picks the largest sensible unit', () => {
	const now = 1_000_000_000;
	assert.deepEqual(relativeTime(now - 30_000, now), { value: -30, unit: 'second' });
	assert.deepEqual(relativeTime(now + 5_000, now), { value: 0, unit: 'second' });
	assert.deepEqual(relativeTime(now - 5 * 60_000, now), { value: -5, unit: 'minute' });
	assert.deepEqual(relativeTime(now - 3 * 3_600_000, now), { value: -3, unit: 'hour' });
	assert.deepEqual(relativeTime(now - 2 * 86_400_000, now), { value: -2, unit: 'day' });
});

test('confirm decisions become reasons, hints and a next step', () => {
	assert.equal(explainDecision(undefined).state, 'free');
	const live = explainDecision({
		required: false,
		blocked: true,
		blocked_why: '真实账户的脚本交易需要预授权规则：请在 dashboard 创建',
		reasons: ['脚本含 trade 能力，需要确认'],
		preview_hints: ['脚本哈希', '能力清单']
	});
	assert.equal(live.state, 'blocked');
	assert.equal(live.next, 'preauth');
	assert.deepEqual(
		live.reasons.map((r) => r.key),
		['trade']
	);
	assert.deepEqual(
		live.hints.map((h) => h.key),
		['hash', 'caps']
	);
	const ok = explainDecision({
		required: true,
		reasons: ['strategy 槽会影响订单，需要确认', '将替换正在生效的版本，请对比 diff 后确认', '??']
	});
	assert.equal(ok.state, 'confirm');
	assert.deepEqual(
		ok.reasons.map((r) => r.key),
		['strategy', 'replace', undefined]
	);
	assert.equal(ok.reasons[2].raw, '??');
	assert.equal(explainDecision({ blocked: true, blocked_why: 'other' }).next, undefined);
	assert.equal(reasonKey('真实账户交易：已有预授权规则，仍需人工确认本次变更'), 'preauth_covered');
	assert.equal(reasonKey('脚本含 net 能力，会访问外部网络'), 'net');
	assert.equal(reasonKey('dry_run/paper 环境允许 trade，但仍需确认'), 'paper_trade');
	assert.equal(hintKey('carrier 与 max_cost'), 'limits');
	assert.equal(hintKey('预授权规则 id'), 'rule_id');
	assert.equal(hintKey('预授权规则：每日 3 次'), 'preauth');
	assert.equal(hintKey('展示新旧版本 diff'), 'diff');
});

test('script errors keep the line and the how-to-fix hint', () => {
	const view = errorView({
		kind: 'runtime',
		message: ' boom ',
		line: 7,
		hint: ' use ctx.data.series '
	});
	assert.deepEqual(view, {
		kind: 'runtime',
		message: 'boom',
		line: 7,
		hint: 'use ctx.data.series'
	});
	assert.equal(errorView({ kind: 'weird', message: 'm' }).kind, undefined);
	assert.equal(errorView({ kind: 'syntax', line: 0 }).line, undefined);
	assert.equal(errorView({ kind: 'syntax' }).hint, undefined);
});

test('http status codes map to a failure sentence', () => {
	assert.equal(failureKey(401), 'denied');
	assert.equal(failureKey(403), 'denied');
	assert.equal(failureKey(404), 'missing');
	assert.equal(failureKey(503), 'unavailable');
	assert.equal(failureKey(409), 'conflict');
	assert.equal(failureKey(429), 'busy');
	assert.equal(failureKey(400), 'bad_request');
	assert.equal(failureKey(500), 'generic');
});

test('pending approvals are matched per script and ignore rule proposals', () => {
	const items = [
		{ id: '1', kind: 'activate', status: 'pending', script: 'a' },
		{ id: '2', kind: 'activate', status: 'rejected', script: 'a' },
		{ id: '3', kind: 'preauth', status: 'pending', script: 'a' },
		{ id: '4', kind: 'rollback', status: 'pending', script: 'b' }
	];
	assert.deepEqual(
		pendingFor(items, 'a').map((i) => i.id),
		['1']
	);
	assert.deepEqual(pendingFor(undefined, 'a'), []);
});

test('diff folds long unchanged runs and keeps context around changes', () => {
	const a = Array.from({ length: 30 }, (_, i) => `l${i}`).join('\n');
	const b = a.replace('l15', 'changed');
	const rows = diffLines(a, b);
	assert.equal(changedLines(rows), 2);
	const view = collapseDiff(rows, 2);
	assert.equal(view.filter((r) => r.kind === 'skip').length, 2);
	assert.equal(view[0].kind, 'skip');
	assert.equal(view[0].count, 13);
	assert.equal(view.filter((r) => r.kind === 'add').length, 1);
	assert.deepEqual(collapseDiff(diffLines('x', 'x')), [{ kind: 'skip', count: 1 }]);
});

test('confirm preview prefers stable codes and falls back to text', () => {
	const coded = explainDecision({
		required: true,
		reasons: ['english text that no longer matches any keyword', 'unrecognised text'],
		reason_codes: ['has_trade_capability', 'some_future_code'],
		preview_hints: ['whatever', 'free hint'],
		hint_codes: ['script_hash', 'some_future_hint']
	});
	assert.deepEqual(
		coded.reasons.map((r) => r.key),
		['trade', undefined]
	);
	assert.equal(coded.reasons[1].raw, 'unrecognised text');
	assert.deepEqual(
		coded.hints.map((h) => h.key),
		['hash', undefined]
	);
	// An unknown code keeps the keyword mapping of the text.
	assert.equal(
		explainDecision({
			required: true,
			reasons: ['它会替换正在生效的版本'],
			reason_codes: ['new_code']
		}).reasons[0].key,
		'replace'
	);
	// A shorter code list does not break the pairing.
	assert.equal(
		explainDecision({
			required: true,
			reasons: ['a', '它是 strategy 槽'],
			reason_codes: ['has_net_capability']
		}).reasons[0].key,
		'net'
	);
	assert.equal(reasonKeyOfCode('replaces_active'), 'replace');
	assert.equal(reasonKeyOfCode('nope'), undefined);
	assert.equal(hintKeyOfCode('show_diff'), 'diff');
});

test('every documented reason and hint code has a key', () => {
	for (const code of [
		'unknown_operation',
		'run_effects_trade',
		'strategy_affects_orders',
		'has_trade_capability',
		'filter_changes_live_symbols',
		'replaces_active',
		'has_net_capability',
		'live_trade_preauthorized',
		'dry_run_trade_needs_confirm'
	])
		assert.ok(reasonKeyOfCode(code), code);
	for (const code of [
		'script_hash',
		'capability_list',
		'triggers',
		'symbols_timeframes',
		'signal_notify_audit',
		'preauth_rule',
		'account',
		'carrier_max_cost',
		'preauth_rule_id',
		'show_diff'
	])
		assert.ok(hintKeyOfCode(code), code);
});

test('blocked_code decides where a blocked activation continues', () => {
	const blocked = explainDecision({
		blocked: true,
		blocked_why: 'English explanation',
		blocked_code: 'live_trade_blocked'
	});
	assert.equal(blocked.state, 'blocked');
	assert.equal(blocked.next, 'preauth');
	assert.equal(
		explainDecision({ blocked: true, blocked_why: 'needs 预授权', blocked_code: 'other_code' })
			.next,
		undefined
	);
	assert.equal(explainDecision({ blocked: true, blocked_why: 'needs 预授权' }).next, 'preauth');
});

test('auto rollback note says which version failed, what runs now and when', () => {
	const base = { name: 'a', version: 4 };
	assert.equal(rollbackNote({ ...base, active: { version: 2 } }), undefined);
	assert.deepEqual(
		rollbackNote({
			...base,
			active: { version: 2 },
			auto_rolled_back: true,
			auto_rolled_back_from: 3,
			auto_rolled_back_at_ms: 99
		}),
		{ kind: 'to', from: 3, to: 2, atMs: 99 }
	);
	assert.deepEqual(
		rollbackNote({ ...base, active: null, auto_rolled_back: true, auto_rolled_back_from: 3 }),
		{ kind: 'off', from: 3, atMs: undefined }
	);
	assert.equal(
		rollbackNote({
			...base,
			active: { version: 2 },
			auto_rolled_back: true,
			auto_rolled_back_from: 0
		}).from,
		undefined
	);
});
