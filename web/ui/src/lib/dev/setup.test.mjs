import assert from 'node:assert/strict';
import test from 'node:test';
import { failureKind, secretDisplay, secretMask, setupChanges, sharedDraft } from './setup.ts';

const field = (key, group, kind, value) => ({ key, group, kind, value, effect: 'restart' });
const fields = [
	field('database.url', 'database', 'secret', secretMask),
	field('database.max_pool_size', 'database', 'number', 10),
	field('market.label', 'market', 'text', 'crypto'),
	field('market.venue', 'market', 'text', 'exchange-a'),
	field('account.name', 'account', 'text', 'primary'),
	field('account.no_trade', 'account', 'boolean', true),
	field('account.api_key', 'account', 'secret', '$KEY'),
	field('account.api_secret', 'account', 'secret', secretMask),
	field('stake_amount', 'backtest', 'number', 10),
	field('time_start', 'backtest', 'text', ''),
	field('bt_strict', 'backtest', 'boolean', true)
];

test('changes preserve booleans and date strings, coerce numbers and omit unchanged values', () => {
	assert.deepEqual(
		setupChanges(
			fields,
			{
				stake_amount: '12.5',
				bt_strict: false,
				'database.max_pool_size': '10',
				time_start: '20260101'
			},
			{},
			'primary',
			false
		),
		{
			changes: { stake_amount: 12.5, bt_strict: false, time_start: '20260101' },
			errors: {}
		}
	);
	assert.deepEqual(
		setupChanges(
			fields,
			{ stake_amount: '', 'database.max_pool_size': 'NaN' },
			{},
			'primary',
			false
		).errors,
		{ stake_amount: 'required', 'database.max_pool_size': 'invalid' }
	);
});

test('credential edits are explicit and scoped to a selected account', () => {
	assert.equal(secretDisplay('${API_SECRET}'), '${API_SECRET}');
	assert.equal(secretDisplay('unexpected cleartext'), secretMask);
	assert.deepEqual(setupChanges(fields, {}, {}, 'primary', false).changes, {});
	const keyChange = { 'account.api_key': '$NEW_KEY', 'account.api_secret': secretMask };
	assert.deepEqual(setupChanges(fields, {}, keyChange, 'secondary', false).changes, {
		'account.name': 'secondary',
		'account.api_key': '$NEW_KEY'
	});
	assert.deepEqual(setupChanges(fields, {}, keyChange, '', false).errors, {
		'account.name': 'required'
	});
	assert.deepEqual(setupChanges(fields, {}, {}, 'new-account', true).changes, {
		'account.name': 'new-account',
		'account.no_trade': true
	});
	assert.deepEqual(
		setupChanges(fields, { 'account.no_trade': false }, {}, 'new-account', true).changes,
		{ 'account.name': 'new-account', 'account.no_trade': false }
	);
});

test('account switches only carry changed shared non-secret inputs', () => {
	assert.deepEqual(
		sharedDraft(fields, {
			'account.name': 'secondary',
			'account.no_trade': false,
			'account.api_key': '$KEY',
			'database.url': '$DB',
			'market.venue': 'exchange-b',
			stake_amount: 10,
			bt_strict: false
		}),
		{ 'market.venue': 'exchange-b', bt_strict: false }
	);
});

test('connection tests send only drafts relevant to the selected target', () => {
	const draft = {
		'database.max_pool_size': '14',
		'market.venue': 'exchange-b',
		stake_amount: 'invalid'
	};
	const replacements = { 'database.url': '$DB', 'account.api_key': '$KEY' };
	assert.deepEqual(setupChanges(fields, draft, replacements, 'primary', false, 'database'), {
		changes: { 'database.max_pool_size': 14, 'database.url': '$DB' },
		errors: {}
	});
	assert.deepEqual(setupChanges(fields, draft, replacements, 'primary', false, 'market'), {
		changes: {
			'market.venue': 'exchange-b',
			'market.label': 'crypto',
			'account.name': 'primary',
			'account.api_key': '$KEY'
		},
		errors: {}
	});
});

test('rejected inputs are not reported as a failed connection', () => {
	assert.equal(failureKind(400, { 'database.max_pool_size': 'invalid' }), 'invalid_fields');
	assert.equal(failureKind(400, { 'database.url': 'connection_failed' }), 'other');
	assert.equal(failureKind(502, {}), 'other');
	assert.equal(failureKind(409, {}), 'conflict');
});
