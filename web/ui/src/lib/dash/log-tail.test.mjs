import assert from 'node:assert/strict';
import test from 'node:test';
import { mergeLogTail } from './log-tail.ts';

test('live tail preserves paginated history and merges at a UTF-8 byte offset', () => {
  const previous = { start: 20, text: '旧记录\nrecent\n' };
  const latest = { start: 30, text: 'recent\nnew\n' };
  const merged = mergeLogTail(previous, latest);
  assert.deepEqual(merged, { start: 20, text: '旧记录\nrecent\nnew\n' });
  assert.deepEqual(mergeLogTail(merged, latest), merged);
});

test('a truncated, changed, or disjoint tail replaces stale history', () => {
  const previous = { start: 20, text: 'old\nrecent\n' };
  for (const latest of [
    { start: 0, text: 'rotated\n' },
    { start: 24, text: 'different\n' },
    { start: 80, text: 'another\n' },
  ]) {
    assert.deepEqual(mergeLogTail(previous, latest), latest);
  }
});
