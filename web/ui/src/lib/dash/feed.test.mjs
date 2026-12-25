import assert from 'node:assert/strict';
import test from 'node:test';
import { feedStale } from './feed.ts';

const min = 60_000;
const now = 1_700_000_000_000;
const feed = (bar, extra = {}) => ({
	now_ms: now,
	start_ms: now - 60 * min,
	min_timeframe_ms: min,
	last_bar_ms: bar,
	expected_bar_ms: bar,
	...extra
});

test('stale when the newest closed bar is older than three of the smallest timeframe', () => {
	assert.equal(feedStale(feed(now - 3 * min)), null);
	assert.deepEqual(feedStale(feed(now - 3 * min - 1)), {
		ageMs: 3 * min + 1,
		tfMs: min,
		noBar: false,
		pair: ''
	});
});

test('closed market time does not count', () => {
	assert.equal(feedStale(feed(now - 600 * min, { expected_bar_ms: now + 30 * min })), null);
});

test('a bot that never received a bar is judged from its start', () => {
	const none = feed(undefined, { expected_bar_ms: undefined });
	assert.equal(feedStale(none)?.noBar, true);
	assert.equal(feedStale({ ...none, start_ms: now - min }), null);
});

test('nothing to judge without jobs or facts', () => {
	assert.equal(feedStale(undefined), null);
	assert.equal(feedStale(feed(now - 60 * min, { min_timeframe_ms: undefined })), null);
});
