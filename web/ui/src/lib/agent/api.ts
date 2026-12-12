import { get } from 'svelte/store';
import { acc } from '$lib/dash/store';
import { site } from '$lib/stores/site';
import { getAccApi, getApi } from '$lib/netio';
import { dashboardUser } from '$lib/dash/request-account';
import { readAgentStream, type AgentEvent } from './stream';
import { uiCaps, type UIOutcome } from './uibus';
import type { PageDraft, PageSelection } from './context';

export type ChatMessage = { role: 'user' | 'assistant'; content: string };
export type PageContext = {
	page?: string;
	task_id?: number;
	symbol?: string;
	timeframe?: string;
	start_ms?: number;
	end_ms?: number;
	selection?: PageSelection;
	draft?: PageDraft;
};

// In-memory page selections can supplement the current route URL.
export const agentContext = Symbol('agentContext');
export type SetAgentContext = (value: Partial<PageContext>) => void;

export function agentScope(account: { id: string; token: string }) {
	// JWT claims are used here only to namespace local display history.
	return JSON.stringify(['live', account.id, dashboardUser(account.token)]);
}

export function pageContext(url: {
	pathname: string;
	searchParams: Pick<URLSearchParams, 'get'>;
}): PageContext {
	const search = url.searchParams;
	const integer = (value: string | null) => {
		const number = Number(value);
		return Number.isSafeInteger(number) && number > 0 ? number : undefined;
	};
	return {
		page: url.pathname,
		task_id: /\/(?:backtest\/item|data\/download)\/?$/.test(url.pathname)
			? integer(search.get('id'))
			: undefined,
		symbol: search.get('symbol') || search.get('pair') || undefined,
		timeframe: search.get('timeframe') || undefined,
		start_ms: integer(search.get('start_ms')),
		end_ms: integer(search.get('end_ms'))
	};
}

export async function agentStatus(live: boolean) {
	const result = live ? await getAccApi('/agent/status') : await getApi('/dev/agent/status');
	return {
		status:
			result.code === 200
				? result.ready
					? ''
					: String(result.status || 'chat_failed')
				: 'chat_failed',
		shareTradingData: result.code === 200 && result.share_trading_data === true
	};
}

function agentEndpoint(live: boolean, name: 'chat' | 'ui_result') {
	const headers: Record<string, string> = { 'Content-Type': 'application/json' };
	if (!live) return { url: get(site).apiHost + '/api/dev/agent/' + name, headers };
	const account = get(acc);
	if (!account.account || !account.token) throw new Error('chat_failed');
	headers['X-Account'] = account.account;
	headers['X-Authorization'] = 'Bearer ' + account.token;
	return { url: account.url + '/api/bot/agent/' + name, headers };
}

/** Reports the outcome of a ui_cmd so the backend can answer the waiting tool call. */
export async function reportUIResult(live: boolean, id: string, outcome: UIOutcome) {
	try {
		const { url, headers } = agentEndpoint(live, 'ui_result');
		await fetch(url, {
			method: 'POST',
			headers,
			body: JSON.stringify({
				id,
				applied: outcome.applied,
				reason: outcome.reason,
				detail: outcome.detail
			})
		});
	} catch {
		// The backend times the command out; nothing else to do here.
	}
}

export async function chat(
	live: boolean,
	messages: ChatMessage[],
	context: PageContext,
	shareTradingData: boolean,
	signal: AbortSignal,
	receive: (event: AgentEvent) => void
) {
	const { url, headers } = agentEndpoint(live, 'chat');
	headers.Accept = 'text/event-stream';
	const response = await fetch(url, {
		method: 'POST',
		headers,
		body: JSON.stringify({ messages, context, share_trading_data: shareTradingData, ui: uiCaps() }),
		signal
	});
	if (response.status === 409) throw new Error('sharing_policy_changed');
	if (
		!response.ok ||
		!response.body ||
		!response.headers.get('content-type')?.startsWith('text/event-stream')
	) {
		throw new Error('chat_failed');
	}
	await readAgentStream(response.body, receive);
}
