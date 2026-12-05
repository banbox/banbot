import { get } from 'svelte/store';
import { acc } from '$lib/dash/store';
import { site } from '$lib/stores/site';
import { getAccApi, getApi, postAccApi } from '$lib/netio';
import { readAgentStream, type AgentEvent, type AgentResult } from './stream';

export type ChatMessage = { role: 'user' | 'assistant'; content: string };
export type PageContext = {
	page?: string;
	task_id?: number;
	symbol?: string;
	timeframe?: string;
	start_ms?: number;
	end_ms?: number;
};

// In-memory page selections can supplement the current route URL.
export const agentContext = Symbol('agentContext');
export type SetAgentContext = (value: Partial<PageContext>) => void;

export function agentScope(account: { id: string; token: string }) {
	// JWT claims are used here only to namespace local display history.
	let user = '';
	try {
		const payload = account.token.split('.')[1].replace(/-/g, '+').replace(/_/g, '/');
		const bytes = Uint8Array.from(atob(payload), (character) => character.charCodeAt(0));
		user = JSON.parse(new TextDecoder().decode(bytes)).user || '';
	} catch {
		// Invalid tickets cannot make authenticated requests.
	}
	return JSON.stringify(['live', account.id, user]);
}

export function pageContext(url: { pathname: string; searchParams: Pick<URLSearchParams, 'get'> }): PageContext {
	const search = url.searchParams;
	const integer = (value: string | null) => {
		const number = Number(value);
		return Number.isSafeInteger(number) && number > 0 ? number : undefined;
	};
	return {
		page: url.pathname,
		task_id: /\/(?:backtest\/item|data\/download)\/?$/.test(url.pathname) ? integer(search.get('id')) : undefined,
		symbol: search.get('symbol') || search.get('pair') || undefined,
		timeframe: search.get('timeframe') || undefined,
		start_ms: integer(search.get('start_ms')),
		end_ms: integer(search.get('end_ms'))
	};
}

export async function agentStatus(live: boolean) {
	const result = live ? await getAccApi('/agent/status') : await getApi('/dev/agent/status');
	return {
		status: result.code === 200 ? (result.ready ? '' : String(result.status || 'chat_failed')) : 'chat_failed',
		shareTradingData: result.code === 200 && result.share_trading_data === true
	};
}

export async function chat(
	live: boolean,
	messages: ChatMessage[],
	context: PageContext,
	shareTradingData: boolean,
	signal: AbortSignal,
	receive: (event: AgentEvent) => void
) {
	const headers: Record<string, string> = { 'Content-Type': 'application/json', Accept: 'text/event-stream' };
	let url = get(site).apiHost + '/api/dev/agent/chat';
	if (live) {
		const account = get(acc);
		if (!account.account || !account.token) throw new Error('chat_failed');
		url = account.url + '/api/bot/agent/chat';
		headers['X-Account'] = account.account;
		headers['X-Authorization'] = 'Bearer ' + account.token;
	}
	const response = await fetch(url, {
		method: 'POST',
		headers,
		body: JSON.stringify({ messages, context, share_trading_data: shareTradingData }),
		signal
	});
	if (response.status === 409) throw new Error('sharing_policy_changed');
	if (!response.ok || !response.body || !response.headers.get('content-type')?.startsWith('text/event-stream')) {
		throw new Error('chat_failed');
	}
	await readAgentStream(response.body, receive);
}

export async function confirm(token: string): Promise<AgentResult> {
	const result = await postAccApi('/agent/confirm', { token });
	if (result.code !== 200) throw new Error('confirmation_unavailable');
	return { source: result.source, data: result.data, error: result.error };
}
