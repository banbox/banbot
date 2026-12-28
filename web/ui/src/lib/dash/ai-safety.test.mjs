import assert from 'node:assert/strict';
import test from 'node:test';
import {
	usageRatio,
	usageNearLimit,
	durationParts,
	remainingMs,
	isSelf,
	killErrorKey,
	decisionErrorKey,
	reasonKey,
	ruleCode,
	scriptDecisionKey,
	ruleCreateErrorKey,
	parseSymbols,
	validateRuleForm,
	buildRuleBody,
	restatement,
	ruleStatus,
	ruleRestatement,
	visibleText,
	mergeTodos,
	realAccountState,
	failureReason,
	REASON_CODES,
	limitUse,
	amountUses,
	approvalRuleStatus,
	ruleValidity,
	approvalDailyUsage,
	asAmounts,
	readApprovalRule
} from './ai-safety-logic.ts';

const form = (patch = {}) => ({
	script: 'grid',
	hash: 'abc123',
	symbols: 'btc/usdt, ETH/USDT',
	maxCost: 200,
	dailyNotional: 1000,
	dailyCount: 5,
	reduceOnly: false,
	validHours: 168,
	...patch
});

test('usage ratio is clamped and tolerates a missing limit', () => {
	assert.equal(usageRatio(250, 1000), 0.25);
	assert.equal(usageRatio(2000, 1000), 1);
	assert.equal(usageRatio(5, 0), 0);
	assert.equal(usageRatio(-1, 10), 0);
	assert.equal(usageRatio(NaN, 10), 0);
	assert.equal(usageNearLimit(900, 1000), true);
	assert.equal(usageNearLimit(899, 1000), false);
});

test('duration keeps the two most significant units', () => {
	assert.deepEqual(durationParts(0), []);
	assert.deepEqual(durationParts(-5), []);
	assert.deepEqual(durationParts(1), [['s', 1]]);
	assert.deepEqual(durationParts(90_000), [
		['m', 1],
		['s', 30]
	]);
	assert.deepEqual(durationParts(3_600_000), [['h', 1]]);
	assert.deepEqual(durationParts(2 * 86400_000 + 3 * 3600_000 + 59_000), [
		['d', 2],
		['h', 3]
	]);
	assert.deepEqual(durationParts(86400_000 + 60_000), [['d', 1]]);
	assert.equal(remainingMs(1000, 4000), 0);
	assert.equal(remainingMs(5000, 4000), 1000);
});

test('self approval is only detected for a known user', () => {
	assert.equal(isSelf('amy', 'amy'), true);
	assert.equal(isSelf('amy', 'bob'), false);
	assert.equal(isSelf('', ''), false);
});

test('kill switch status codes map to actionable keys', () => {
	assert.equal(killErrorKey(401), 'password');
	assert.equal(killErrorKey(409), 'blocked');
	assert.equal(killErrorKey(403), 'forbidden');
	assert.equal(killErrorKey(400), 'missing');
	assert.equal(killErrorKey(0), 'network');
	assert.equal(killErrorKey(500), 'other');
});

test('approval failures separate kill switch, limits and rules', () => {
	assert.equal(decisionErrorKey(423, '423: kill_switch'), 'kill_switch');
	assert.equal(decisionErrorKey(423, 'principal_paused:abc'), 'principal_paused');
	assert.equal(decisionErrorKey(429, 'daily_limit'), 'daily_limit');
	assert.equal(decisionErrorKey(429, ''), 'busy');
	assert.equal(decisionErrorKey(409, 'preview_changed'), 'preview_changed');
	assert.equal(decisionErrorKey(409, '409: rule_order_limit'), 'rule');
	assert.equal(decisionErrorKey(409, 'Conflict'), undefined);
	assert.equal(decisionErrorKey(401, 'Unauthorized'), undefined);
	assert.equal(decisionErrorKey(503, 'approval journal unavailable'), 'unavailable');
});

test('stored failure reasons and rule codes', () => {
	assert.equal(reasonKey('kill_switch'), 'kill_switch');
	assert.equal(reasonKey('rule_daily_limit'), 'rule');
	assert.equal(reasonKey('preview_changed'), 'preview_changed');
	assert.equal(reasonKey('approval_expired'), undefined);
	assert.equal(reasonKey(undefined), undefined);
	assert.equal(ruleCode('rule_order_limit'), 'order_limit');
	assert.equal(ruleCode('409: rule_reduce_only'), 'reduce_only');
	assert.equal(ruleCode('nope'), undefined);
});

test('script decision and create errors', () => {
	assert.equal(scriptDecisionKey(401), 'password');
	assert.equal(scriptDecisionKey(404), 'gone');
	assert.equal(scriptDecisionKey(409), 'changed');
	assert.equal(scriptDecisionKey(423), 'changed');
	assert.equal(
		ruleCreateErrorKey(400, 'no stored version of the script has this program hash'),
		'script_changed'
	);
	assert.equal(ruleCreateErrorKey(400, 'symbols must list at least one symbol'), 'invalid');
	assert.equal(ruleCreateErrorKey(409, 'paper'), 'dry_run');
});

test('symbols are split, upper-cased and de-duplicated', () => {
	assert.deepEqual(parseSymbols(' btc/usdt,ETH/USDT  btc/usdt；sol/usdt '), [
		'BTC/USDT',
		'ETH/USDT',
		'SOL/USDT'
	]);
	assert.deepEqual(parseSymbols('  '), []);
});

test('the form mirrors the server rules', () => {
	assert.deepEqual(validateRuleForm(form()), []);
	assert.deepEqual(validateRuleForm(form({ script: '', hash: '' })), ['script']);
	assert.deepEqual(validateRuleForm(form({ symbols: ' ' })), ['symbols']);
	assert.deepEqual(validateRuleForm(form({ maxCost: null })), ['max_cost']);
	assert.deepEqual(validateRuleForm(form({ dailyCount: 2.5 })), ['daily_count']);
	assert.deepEqual(validateRuleForm(form({ maxCost: 500, dailyNotional: 100 })), [
		'daily_below_order'
	]);
	assert.deepEqual(validateRuleForm(form({ validHours: 169 })), ['valid_hours']);
	assert.deepEqual(validateRuleForm(form({ validHours: 0 })), ['valid_hours']);
	// reduce-only rules do not need limits
	assert.deepEqual(
		validateRuleForm(
			form({ reduceOnly: true, maxCost: null, dailyNotional: null, dailyCount: null })
		),
		[]
	);
});

test('the request body carries normalised values', () => {
	assert.deepEqual(buildRuleBody(form({ validHours: 24 }), 'pw'), {
		script: 'grid',
		hash: 'abc123',
		symbols: ['BTC/USDT', 'ETH/USDT'],
		max_cost: 200,
		daily_max_notional: 1000,
		daily_max_count: 5,
		reduce_only: false,
		valid_hours: 24,
		password: 'pw'
	});
});

test('the restated limit follows the form and is empty while invalid', () => {
	assert.deepEqual(restatement(form()), {
		script: 'grid',
		symbols: 'BTC/USDT, ETH/USDT',
		maxCost: 200,
		dailyNotional: 1000,
		dailyCount: 5,
		reduceOnly: false,
		carrier: '',
		validUnit: 'day',
		validValue: 7
	});
	assert.equal(restatement(form({ validHours: 1 })).validUnit, 'hour');
	assert.equal(restatement(form({ validHours: 72 })).validValue, 3);
	assert.equal(restatement(form({ maxCost: 0 })), undefined);
});

test('rule status turns expired by the clock', () => {
	assert.equal(ruleStatus({ status: 'active', valid_until_ms: 100 }, 99), 'active');
	assert.equal(ruleStatus({ status: 'active', valid_until_ms: 100 }, 100), 'expired');
	assert.equal(ruleStatus({ status: 'revoked', valid_until_ms: 1000 }, 1), 'revoked');
});

test('to-dos merge both kinds, soonest first, expired last, unknown on top', () => {
	const orders = [
		{
			id: 'a',
			action: 'close_order',
			account: 'x',
			applicant: 'ai',
			status: 'pending',
			expires_at_ms: 5000
		},
		{
			id: 'b',
			action: 'close_order',
			account: 'x',
			applicant: 'me',
			status: 'pending',
			expires_at_ms: 900
		},
		{
			id: 'c',
			action: 'force_enter',
			account: 'x',
			applicant: 'ai',
			status: 'unknown',
			expires_at_ms: 100
		},
		{
			id: 'd',
			action: 'force_enter',
			account: 'x',
			applicant: 'ai',
			status: 'succeeded',
			expires_at_ms: 9000
		}
	];
	const scripts = [
		{
			id: 'sap_1',
			kind: 'preauth',
			status: 'pending',
			script: 'grid',
			applicant: 'ai',
			expires_at_ms: 3000
		},
		{
			id: 'sap_2',
			kind: 'activate',
			status: 'rejected',
			script: 'grid',
			applicant: 'ai',
			expires_at_ms: 3000
		}
	];
	const todos = mergeTodos(orders, scripts, 'me', 1000);
	assert.deepEqual(
		todos.map((t) => t.id),
		['c', 'sap_1', 'a', 'b']
	);
	assert.equal(todos[0].needsVerify, true);
	assert.equal(todos[0].expired, false);
	assert.equal(todos.find((t) => t.id === 'b').expired, true);
	assert.equal(todos.find((t) => t.id === 'b').self, true);
	assert.equal(todos.find((t) => t.id === 'a').self, false);
});

test('real account state is off unless the server accepted the switch', () => {
	assert.equal(realAccountState(undefined), undefined);
	assert.equal(realAccountState({ real_account: false, approvals_enabled: false }), 'paper');
	assert.equal(realAccountState({ real_account: true, approvals_enabled: false }), 'off');
	assert.equal(realAccountState({ real_account: true, approvals_enabled: true }), 'on');
});

test('every reason code maps to itself and unknown codes keep the raw text', () => {
	for (const code of REASON_CODES)
		assert.deepEqual(failureReason(code, 'whatever'), { key: code, raw: 'whatever' });
	assert.deepEqual(failureReason('other', 'something odd'), { raw: 'something odd' });
	assert.deepEqual(failureReason('brand_new_code', 'raw text'), { raw: 'raw text' });
	assert.deepEqual(failureReason(undefined, undefined), { raw: '' });
});

test('legacy reason text still maps when the server sends no code', () => {
	assert.equal(failureReason(undefined, 'kill_switch').key, 'kill_switch');
	assert.equal(failureReason(undefined, 'rule_order_limit').key, 'rule_order_limit');
	assert.equal(failureReason(undefined, 'rule_pair_not_allowed').key, 'rule_symbol');
	assert.equal(failureReason(undefined, 'rule_no_rule').key, 'rule_missing');
	assert.equal(failureReason(undefined, 'principal_paused:agent1').key, 'principal_paused');
	assert.equal(failureReason(undefined, 'approval_expired').key, 'approval_expired');
	assert.equal(failureReason('other', 'rule_cumulative_limit').key, 'rule_cumulative_limit');
	assert.equal(failureReason(undefined, 'free text').key, undefined);
});

test('usage against a limit: remaining, ratio, near and used up', () => {
	assert.deepEqual(limitUse(250, 1000, 'USDT'), {
		currency: 'USDT',
		used: 250,
		limit: 1000,
		remaining: 750,
		ratio: 0.25,
		near: false,
		over: false
	});
	const near = limitUse(950, 1000);
	assert.equal(near.near, true);
	assert.equal(near.over, false);
	const full = limitUse(1200, 1000);
	assert.equal(full.remaining, 0);
	assert.equal(full.ratio, 1);
	assert.equal(full.over, true);
	assert.equal(limitUse(5, null), undefined);
	assert.equal(limitUse(5, 0), undefined);
	assert.equal(limitUse(undefined, 10).used, 0);
	assert.equal(limitUse(-3, 10).used, 0);
});

test('amount limits are paired per currency and sorted', () => {
	const rows = amountUses({ USDT: 1000, BTC: 1 }, { USDT: 400, ETH: 9 });
	assert.deepEqual(
		rows.map((r) => [r.currency, r.used, r.remaining]),
		[
			['BTC', 0, 1],
			['USDT', 400, 600]
		]
	);
	assert.deepEqual(amountUses(null, { USDT: 1 }), []);
	assert.deepEqual(amountUses({ USDT: 0 }, {}), []);
});

test('rule status follows the time window, falling back to the server status', () => {
	const rule = (p) => ({ status: 'active', valid_from_ms: null, valid_until_ms: null, ...p });
	assert.equal(approvalRuleStatus(rule({}), 1000), 'active');
	assert.equal(approvalRuleStatus(rule({ valid_until_ms: 500 }), 1000), 'expired');
	assert.equal(approvalRuleStatus(rule({ valid_from_ms: 2000 }), 1000), 'not_started');
	assert.equal(
		approvalRuleStatus(rule({ valid_from_ms: 500, valid_until_ms: 5000 }), 1000),
		'active'
	);
	assert.equal(approvalRuleStatus(rule({ status: 'expired' }), 1000), 'expired');
	assert.equal(approvalRuleStatus(rule({ status: 'not_started' }), 1000), 'not_started');
	assert.deepEqual(ruleValidity(rule({ valid_until_ms: 5000 }), 1000), { kind: 'ends', ms: 4000 });
	assert.deepEqual(ruleValidity(rule({ valid_from_ms: 3000 }), 1000), { kind: 'starts', ms: 2000 });
	assert.deepEqual(ruleValidity(rule({ valid_until_ms: 500 }), 1000), { kind: 'ended' });
	assert.deepEqual(ruleValidity(rule({}), 1000), { kind: 'open' });
});

test('daily usage of an approval needs a daily limit to show anything', () => {
	assert.deepEqual(approvalDailyUsage({ notional: { USDT: 5 }, calls: 1 }, null), {
		amounts: [],
		calls: undefined
	});
	const view = approvalDailyUsage(
		{ notional: { USDT: 900 }, calls: 2 },
		{ notional: { USDT: 1000 }, calls: null }
	);
	assert.equal(view.amounts.length, 1);
	assert.equal(view.amounts[0].near, true);
	assert.equal(view.calls, undefined);
	assert.equal(approvalDailyUsage(undefined, { calls: 5 }).calls.remaining, 5);
});

test('rules from the wire are coerced to the shapes the page relies on', () => {
	assert.equal(asAmounts(100), null);
	assert.equal(asAmounts({}), null);
	assert.deepEqual(asAmounts({ USDT: 5, X: 'a' }), { USDT: 5 });
	const rule = readApprovalRule({
		id: 'rule-1',
		index: 1,
		principal: 'agent',
		pairs: ['BTC/USDT'],
		max_order: { USDT: 100 },
		daily_max_notional: null,
		daily_max_calls: 3,
		valid_until_ms: 9,
		used_today: { notional: { USDT: 10 }, calls: 2 },
		status: 'active'
	});
	assert.equal(rule.daily_max_notional, null);
	assert.equal(rule.daily_max_calls, 3);
	assert.equal(rule.valid_from_ms, null);
	assert.deepEqual(rule.used_window, { notional: {}, calls: 0 });
	assert.deepEqual(rule.strategies, []);
});

test('text from a script or an AI client cannot reorder or hide what is read', () => {
	assert.equal(visibleText('a\u202eb\u200bc\u0007\n\td'), 'a\\u{202e}b\\u{200b}c\\u{7}\n\td');
	assert.equal(visibleText('plain 中文 text'), 'plain 中文 text');
});

test('a restatement names the carrier, empty for any strategy', () => {
	const rule = {
		script: 's',
		symbols: ['BTC/USDT'],
		max_cost: 1,
		daily_max_notional: 1,
		daily_max_count: 1,
		reduce_only: false
	};
	assert.equal(ruleRestatement(rule, 24).carrier, '');
	assert.equal(ruleRestatement({ ...rule, carrier: 'js:s' }, 24).carrier, 'js:s');
});
