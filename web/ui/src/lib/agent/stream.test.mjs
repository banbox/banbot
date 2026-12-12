import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readAgentStream } from './stream.ts';

test('reads split UTF-8, CRLF, comments, and tool preview events', async () => {
	const raw = new TextEncoder().encode(
		': connected\n\nevent: text\r\ndata: {"text":"助手"}\r\n\r\n' +
			'event: tool_result\ndata: {"id":"preview","result":{"data":{"confirmation_required":true,"approval_id":"abcdef0123456789abcdef0123456789"}}}\n\n' +
			'event: done\ndata: {}\n\n'
	);
	const stream = new ReadableStream({
		start(controller) {
			for (const byte of raw) controller.enqueue(Uint8Array.of(byte));
			controller.close();
		}
	});
	const messages = [];
	await readAgentStream(stream, (event) => messages.push(event));
	assert.deepEqual(messages, [
		{ type: 'text', text: '助手' },
		{
			type: 'tool_result',
			id: 'preview',
			result: {
				data: { confirmation_required: true, approval_id: 'abcdef0123456789abcdef0123456789' }
			}
		},
		{ type: 'done' }
	]);
});

test('reports premature disconnects', async () => {
	const stream = new Response('event: text\ndata: {"text":"partial"}\n\n').body;
	await assert.rejects(
		readAgentStream(stream, () => {}),
		/stream_closed/
	);
});
