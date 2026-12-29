export type AgentEvent = {
	type: string;
	text?: string;
	code?: string;
	id?: string;
	name?: string;
	account?: string;
	result?: AgentResult;
	op?: string;
	args?: Record<string, unknown>;
	seq?: number;
	session_id?: string;
	kind?: string;
	task_id?: number;
	status?: string;
	sources?: AgentSource[];
	marks?: { segment: number; marks: MarkSpan[] }[];
	withheld?: boolean;
};

export type AgentSource = {
	id: string;
	tool: string;
	label?: string;
	as_of_ms?: number;
	note?: 'failed' | 'withheld' | 'truncated';
};

export type MarkSpan = { start: number; end: number };

export type AgentResult = {
	source?: { task_id?: number | string | null };
	data?: unknown;
	error?: { reason?: string };
};

export async function readAgentStream(
	stream: ReadableStream<Uint8Array>,
	receive: (event: AgentEvent) => void
) {
	const reader = stream.getReader();
	const decoder = new TextDecoder();
	let buffer = '';
	let finished = false;
	try {
		for (;;) {
			const { value, done } = await reader.read();
			if (done) break;
			buffer += decoder.decode(value.slice(), { stream: true });
			for (;;) {
				const delimiter = /\r?\n\r?\n/.exec(buffer);
				if (!delimiter) break;
				const lines = buffer.slice(0, delimiter.index).split(/\r?\n/);
				buffer = buffer.slice(delimiter.index + delimiter[0].length);
				const type = lines
					.find((line) => line.startsWith('event:'))
					?.slice(6)
					.trim();
				const data = lines.filter((line) => line.startsWith('data:'));
				if (!type || !data.length) continue;
				receive({ ...JSON.parse(data.map((line) => line.slice(5).trimStart()).join('\n')), type });
				if (type === 'done' || type === 'error' || type === 'status' || type === 'idle')
					finished = true;
			}
			if (buffer.length > 256 * 1024) throw new Error('invalid_stream');
		}
		if (!finished) throw new Error('stream_closed');
	} finally {
		await reader.cancel().catch(() => {});
		reader.releaseLock();
	}
}
