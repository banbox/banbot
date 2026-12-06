// "Ask the assistant" from elsewhere in the app (palette, script page): the text
// is handed to the assistant panel, which opens itself and sends it.
import { writable } from 'svelte/store';

export const MAX_ASK = 4000;
export const agentAsk = writable<{ text: string; seq: number } | undefined>(undefined);
let seq = 0;

/** Normalizes a question, or returns undefined when there is nothing to ask. */
export function cleanQuestion(text: string): string | undefined {
	const value = text.replace(/\s+/g, ' ').trim().slice(0, MAX_ASK);
	return value || undefined;
}

export function askAssistant(text: string): boolean {
	const value = cleanQuestion(text);
	if (!value) return false;
	agentAsk.set({ text: value, seq: ++seq });
	return true;
}
