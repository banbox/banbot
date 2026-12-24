import assert from 'node:assert/strict';
import test from 'node:test';
import { applyEvent, emptyLog, markedParts } from './session.ts';

const run = [
	{ type: 'user', seq: 1, text: 'check 盈利' },
	{ type: 'text', seq: 2, text: 'looking ' },
	{ type: 'text', seq: 3, text: 'now' },
	{ type: 'tool_call', seq: 4, id: 'a', name: 'get_task' },
	{ type: 'tool_result', seq: 5, id: 'a', name: 'get_task', result: { data: 1 } },
	{ type: 'text', seq: 6, text: '盈利 12%' },
	{
		type: 'sources',
		seq: 7,
		sources: [{ id: 's1', tool: 'get_task' }],
		marks: [{ segment: 1, marks: [{ start: 3, end: 6 }] }]
	},
	{ type: 'done', seq: 8 }
];

test('a replayed log builds the same entries and ignores repeated events', () => {
	const log = emptyLog();
	for (const event of [...run.slice(0, 4), ...run.slice(2)]) applyEvent(log, event);
	assert.deepEqual(
		log.entries.map((e) => Object.keys(e)[0]),
		['message', 'message', 'tool', 'message', 'sources']
	);
	assert.equal(log.entries[1].message.content, 'looking now');
	assert.deepEqual(log.entries[3].marks, [{ start: 3, end: 6 }]);
	assert.equal(log.seq, 8);
	assert.equal(log.open, false);
	assert.deepEqual(markedParts(log.entries[3].message.content, log.entries[3].marks), [
		{ text: '盈利 ', unmatched: false },
		{ text: '12%', unmatched: true }
	]);
});

test('an unfinished turn on an idle server is interrupted, a generated question is a notice', () => {
	const log = emptyLog();
	applyEvent(log, { type: 'user', seq: 1, kind: 'followup', task_id: 3, status: 'succeeded' });
	applyEvent(log, { type: 'idle' });
	assert.ok('notice' in log.entries[0]);
	assert.equal(log.failure, 'interrupted');
});

test('markedParts skips offsets outside the text', () => {
	assert.deepEqual(markedParts('ab', [{ start: 1, end: 9 }]), [{ text: 'ab', unmatched: false }]);
});

test('a paused step is a notice and leaves the turn open', () => {
	const log = emptyLog();
	applyEvent(log, { type: 'user', seq: 1, text: 'save it' });
	applyEvent(log, { type: 'paused', seq: 2, name: 'save' });
	assert.ok('notice' in log.entries[1]);
	assert.equal(log.open, true);
});
