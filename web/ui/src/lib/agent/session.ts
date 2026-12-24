// Turns the events of an assistant conversation into the entries of the panel. A live run and a replay
// of the saved log go through the same reducer. Pure: no browser or app imports.

import type { AgentEvent, AgentSource, MarkSpan } from './stream';

export type ChatMessage = { role: 'user' | 'assistant'; content: string };

export type Entry<UI = unknown> =
	| { message: ChatMessage; marks?: MarkSpan[] }
	| { tool: AgentEvent }
	| { ui: UI }
	| { sources: AgentSource[] }
	| { notice: AgentEvent };

export type SessionLog<UI = unknown> = {
	entries: Entry<UI>[];
	/** Sequence number of the last saved event applied. */
	seq: number;
	/** A turn has started and no event has ended it yet. */
	open: boolean;
	/** Why the latest turn ended without an answer. */
	failure: string;
	/** Indexes of the assistant entries of the current turn, in reply order. */
	turn: number[];
};

export function emptyLog<UI>(): SessionLog<UI> {
	return { entries: [], seq: 0, open: false, failure: '', turn: [] };
}

/** Applies one event. ui_cmd events are left to the caller, which may execute them. */
export function applyEvent<UI>(log: SessionLog<UI>, event: AgentEvent) {
	if (event.seq) {
		if (event.seq <= log.seq) return;
		log.seq = event.seq;
	}
	switch (event.type) {
		case 'user':
			log.open = true;
			log.failure = '';
			log.turn = [];
			log.entries.push(
				event.kind ? { notice: event } : { message: { role: 'user', content: event.text ?? '' } }
			);
			break;
		case 'text': {
			if (!event.text) return;
			const last = log.entries.at(-1);
			if (
				last &&
				'message' in last &&
				last.message.role === 'assistant' &&
				log.turn.at(-1) === log.entries.length - 1
			) {
				last.message.content += event.text;
			} else {
				log.turn.push(log.entries.length);
				log.entries.push({ message: { role: 'assistant', content: event.text } });
			}
			break;
		}
		case 'tool_call':
			log.entries.push({ tool: event });
			break;
		case 'tool_result': {
			const match = log.entries.findLast((e) => 'tool' in e && e.tool.id === event.id);
			if (match && 'tool' in match) match.tool = event;
			else log.entries.push({ tool: event });
			break;
		}
		case 'sources':
			log.entries.push({ sources: event.sources ?? [] });
			for (const segment of event.marks ?? []) {
				const entry = log.entries[log.turn[segment.segment]];
				if (entry && 'message' in entry) entry.marks = segment.marks;
			}
			break;
		case 'notice':
			log.open = false;
			log.entries.push({ notice: event });
			break;
		case 'paused':
			// A step refused because nobody was there; the run goes on.
			log.entries.push({ notice: event });
			break;
		case 'done':
			log.open = false;
			break;
		case 'error':
			log.open = false;
			log.failure = event.code || 'chat_failed';
			break;
		case 'idle':
			// The server has no active run: an unfinished turn was cut off, e.g. by a restart.
			if (log.open) log.failure = 'interrupted';
			log.open = false;
			break;
	}
}

export type TextPart = { text: string; unmatched: boolean };

/** Splits a reply at the unmatched numbers. Offsets are UTF-16 code units, as string indexes. */
export function markedParts(content: string, marks: MarkSpan[] = []): TextPart[] {
	const parts: TextPart[] = [];
	let at = 0;
	for (const mark of marks) {
		if (mark.start < at || mark.end <= mark.start || mark.end > content.length) continue;
		if (mark.start > at) parts.push({ text: content.slice(at, mark.start), unmatched: false });
		parts.push({ text: content.slice(mark.start, mark.end), unmatched: true });
		at = mark.end;
	}
	if (at < content.length) parts.push({ text: content.slice(at), unmatched: false });
	return parts;
}
