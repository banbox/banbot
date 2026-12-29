import { get } from 'svelte/store';
import { acc } from '$lib/dash/store';
import { site } from '$lib/stores/site';
import { getAccApi, getApi } from '$lib/netio';
import { dashboardUser } from '$lib/dash/request-account';
import { readAgentStream, type AgentEvent } from './stream';
import { uiCaps, type UIOutcome } from './uibus';
import type { PageDraft, PageSelection } from './context';

export type { ChatMessage } from './session';
import type { ChatMessage } from './session';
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

export type ModelInfo = {
	name: string;
	model?: string;
	available: boolean;
	reason?: string;
	share_trading_data: boolean;
	share_strategy_source: boolean;
};

export async function agentStatus(live: boolean) {
	const result = live ? await getAccApi('/agent/status') : await getApi('/dev/agent/status');
	const ok = result.code === 200;
	return {
		status: ok
			? result.ready
				? ''
				: String(result.status || 'chat_failed')
			: ('chat_failed' as string),
		shareTradingData: ok && result.share_trading_data === true,
		shareStrategySource: ok && result.share_strategy_source === true,
		defaultModel: ok ? String(result.default_model || '') : '',
		models: ok && Array.isArray(result.models) ? (result.models as ModelInfo[]) : [],
		// Servers without stored conversations keep the history in the browser.
		sessions: ok && result.sessions === true
	};
}

export type SessionInfo = {
	id: string;
	title: string;
	model?: string;
	follow_tasks: boolean;
	daily_check: boolean;
	updated_ms: number;
	last_seq: number;
	pending_tasks: number;
	/** Tasks the conversation still waits for; follow: reported although follow_tasks is off. */
	tasks?: { task_id: number; follow: boolean }[];
	running: boolean;
};

function agentEndpoint(live: boolean, name: string) {
	const headers: Record<string, string> = { 'Content-Type': 'application/json' };
	if (!live) return { url: get(site).apiHost + '/api/dev/agent/' + name, headers };
	const account = get(acc);
	if (!account.account || !account.token) throw new Error('chat_failed');
	headers['X-Account'] = account.account;
	headers['X-Authorization'] = 'Bearer ' + account.token;
	return { url: account.url + '/api/bot/agent/' + name, headers };
}

async function failure(response: Response) {
	const body = await response.text().catch(() => '');
	return new Error(
		['sharing_policy_changed', 'daily_limit', 'session_not_found'].find((code) =>
			body.includes(code)
		) ?? 'chat_failed'
	);
}

async function readEvents(response: Response, receive: (event: AgentEvent) => void) {
	if (
		!response.ok ||
		!response.body ||
		!response.headers.get('content-type')?.startsWith('text/event-stream')
	) {
		throw await failure(response);
	}
	await readAgentStream(response.body, receive);
}

export async function listSessions(live: boolean) {
	const { url, headers } = agentEndpoint(live, 'sessions');
	const response = await fetch(url, { headers });
	if (!response.ok) throw await failure(response);
	const body = await response.json();
	return {
		sessions: (body.sessions ?? []) as SessionInfo[],
		followTasks: body.follow_tasks === true,
		dailyCheck: body.daily_check === true,
		retentionDays: Number(body.retention_days) || 0
	};
}

async function sessionPost(live: boolean, name: string, body: Record<string, unknown>) {
	const { url, headers } = agentEndpoint(live, name);
	const response = await fetch(url, { method: 'POST', headers, body: JSON.stringify(body) });
	if (!response.ok) throw await failure(response);
}

export const updateSession = (
	live: boolean,
	id: string,
	change: { follow_tasks?: boolean; daily_check?: boolean; follow_task_id?: number }
) => sessionPost(live, 'sessions/update', { session_id: id, ...change });
export const deleteSession = (live: boolean, id: string) =>
	sessionPost(live, 'sessions/delete', { session_id: id });
export const cancelRun = (live: boolean, id: string) =>
	sessionPost(live, 'cancel', { session_id: id });

/** Replays a conversation after a sequence number and follows its active run. */
export async function followSession(
	live: boolean,
	id: string,
	after: number,
	signal: AbortSignal,
	receive: (event: AgentEvent) => void
) {
	const { url, headers } = agentEndpoint(live, 'events');
	const query = new URLSearchParams({ session_id: id, after: String(after) });
	headers.Accept = 'text/event-stream';
	await readEvents(await fetch(`${url}?${query}`, { headers, signal }), receive);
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

export type ChatOptions = {
	messages: ChatMessage[];
	context: PageContext;
	shareTradingData: boolean;
	shareStrategySource?: boolean;
	model?: string;
	/** Stored conversation: its ID, or "new". Absent keeps the history in the browser. */
	session?: string;
	follow_tasks?: boolean;
	daily_check?: boolean;
};

export async function chat(
	live: boolean,
	options: ChatOptions,
	signal: AbortSignal,
	receive: (event: AgentEvent) => void
) {
	const { url, headers } = agentEndpoint(live, 'chat');
	headers.Accept = 'text/event-stream';
	const { messages, context, session, model, follow_tasks, daily_check } = options;
	const response = await fetch(url, {
		method: 'POST',
		headers,
		body: JSON.stringify({
			messages,
			context,
			share_trading_data: options.shareTradingData,
			share_strategy_source: options.shareStrategySource,
			model: model || undefined,
			session_id: session && session !== 'new' ? session : undefined,
			new_session: session === 'new' || undefined,
			follow_tasks,
			daily_check,
			ui: uiCaps()
		}),
		signal
	});
	if (response.status === 409) throw await failure(response);
	await readEvents(response, receive);
}
