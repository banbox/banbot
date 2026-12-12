import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import test from 'node:test';
import { compile } from 'svelte/compiler';
import {
	canSendNotificationTest,
	notificationTestReasons,
	notificationTestResults
} from './notification-test.ts';

const channel = { id: 1, type: 'telegram', scope: 'bot', enabled: true };

test('only available delivery for an enabled supported channel with an ID can be tested', () => {
	for (const type of ['email', 'telegram', 'wework']) {
		assert.equal(canSendNotificationTest('available', [{ ...channel, type }]), true);
	}
	for (const delivery of [undefined, 'forbidden', 'unavailable']) {
		assert.equal(canSendNotificationTest(delivery, [channel]), false);
	}
	assert.equal(canSendNotificationTest('available', []), false);
	assert.equal(
		canSendNotificationTest('available', [
			{ ...channel, enabled: false },
			{ ...channel, id: undefined },
			{ ...channel, id: 0 },
			{ ...channel, type: 'unknown' }
		]),
		false
	);
});

test('out-of-order outcomes match channel IDs and drop unexpected provider text', () => {
	const channels = [channel, { ...channel, id: 2 }, { ...channel, id: 3, enabled: false }];
	assert.deepEqual(
		notificationTestResults(
			[
				{ id: 3, status: 'skipped', reason: 'disabled' },
				{
					id: 2,
					status: 'failed',
					reason: 'unexpected provider error',
					detail: 'provider details'
				},
				{ id: 1, status: 'sent' },
				{ id: 4, status: 'sent' },
				{ id: 1, status: 'unexpected' }
			],
			channels
		),
		{
			1: { status: 'sent', reason: undefined },
			2: { status: 'failed', reason: undefined },
			3: { status: 'skipped', reason: 'disabled' }
		}
	);
	for (const reason of notificationTestReasons) {
		assert.equal(
			notificationTestResults([{ id: 1, status: 'failed', reason }], channels)[1].reason,
			reason
		);
	}
	assert.equal(notificationTestResults([{ id: '1', status: 'sent' }], channels), undefined);
	assert.equal(notificationTestResults(undefined, channels), undefined);
});

test('the component compiles and every settings message exists in both locales', () => {
	const filename = 'NotificationSettings.svelte';
	const source = readFileSync(new URL(filename, import.meta.url), 'utf8');
	const { warnings } = compile(source, { filename });
	assert.deepEqual(warnings, []);
	const keys = [...source.matchAll(/\bm\.(u6_settings_\w+)/g)].map((match) => match[1]);
	for (const locale of ['en-US', 'zh-CN']) {
		const messages = JSON.parse(
			readFileSync(new URL(`../../../../messages/${locale}.json`, import.meta.url), 'utf8')
		);
		for (const key of keys) assert.ok(messages[key]?.trim(), `${locale} missing ${key}`);
	}
});
