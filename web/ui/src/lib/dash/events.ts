import { getAccApi } from '$lib/netio';
import { site } from '$lib/stores/site';
import { acc } from './store';
import type { BotAccount } from './types';
import { dashboardReceiver, type DashboardTopic } from './events-protocol';
import type { FactorState } from '$lib/results/live-api';
import type { LiveEventsMessage, LiveFrame } from '$lib/ws.gen';
import { alerts } from '$lib/stores/alerts';
import * as m from '$lib/paraglide/messages';
import { rejectLabel } from './reject-label';

export type { DashboardTopic } from './events-protocol';
export type DashboardSignal = {
	state: 'normal' | 'stalled' | 'error' | 'unknown';
	updated_ms: number;
};

export interface ExecutionStatus {
	health: Record<'process' | 'market' | 'connection' | 'reconciliation', DashboardSignal> & {
		strategy?: DashboardSignal;
	};
	strategy_jobs?: {
		pair: string;
		tf: string;
		strategy: string;
		last_bar_ms: number;
		expected_bar_ms: number;
		state: DashboardSignal['state'];
	}[];
	factor_targets?: FactorState;
	mode: 'embedded' | 'hub' | 'legacy';
	environment: string;
	currency: string;
	equity: number | null;
	available: number | null;
	recovery: string;
	sender_pid: number | null;
	risk_frozen: boolean | null;
	lots: { id: string; strategy: string; instrument: string; steps: number; cost: string }[] | null;
	orders:
		| {
				id: string;
				instrument: string;
				side: string;
				state: string;
				steps: number;
				filled: number;
				uncertain: boolean;
		  }[]
		| null;
	/** Settlement delivery state; Hub / Robot keep the Go field names of execution.SettleStatus / SettleHealth. */
	settlement?: {
		degraded: boolean;
		hub?: { Degraded?: boolean; Failing?: { EventID?: string; Kind?: string }[] | null } | null;
		robot?: { Degraded?: boolean; Event?: string; Cause?: string; Since?: number } | null;
	} | null;
	/** Order-rate guard of an embedded execution account. */
	order_halt?: {
		halted: boolean;
		since_ms?: number;
		sent?: number;
		limit?: number;
		window_ms?: number;
	} | null;
	/** Contract rolls whose old leg could not be closed. */
	roll_failures?:
		| {
				order_id: number;
				from: string;
				to?: string;
				strategy: string;
				reason?: string;
				tries: number;
				qty: number;
				at_ms: number;
		  }[]
		| null;
}

export interface RiskSummary {
	currency: string;
	gross_exposure: string | null;
	positions: { instrument: string; direction: 'long' | 'short'; notional: string | null }[] | null;
	margin_used: number | null;
	daily_drawdown: number | null;
	account_drawdown: number | null;
	exit_alerts?: {
		instrument: string;
		strategy: string;
		order_id: string;
		code: string;
		retried?: boolean;
		at_ms: number;
	}[];
	entry_enabled: boolean | null;
	entry_until_ms: number;
}

export async function getExecutionStatus(includeFactorTargets = false) {
	const response = await getAccApi(
		includeFactorTargets ? '/exec_status?factor_targets=1' : '/exec_status'
	);
	return response.code === 200 ? (response as unknown as ExecutionStatus) : null;
}

export async function getRiskSummary() {
	const response = await getAccApi('/risk_summary');
	return response.code === 200 ? (response as unknown as RiskSummary) : null;
}

function protocolAccount(account: string) {
	const bytes = new TextEncoder().encode(account);
	return btoa(Array.from(bytes, (byte) => String.fromCharCode(byte)).join(''))
		.replaceAll('+', '-')
		.replaceAll('/', '_')
		.replace(/=+$/, '');
}

// several watchers of one page receive the same notice
const noticed = new Set<number | string>();

/** A manual entry refused after it was submitted has no request left to answer: tell the operator here. */
function noticeRejected(data: LiveEventsMessage) {
	const change = data.change;
	const rejected = change?.rejected;
	if (!change?.order_id || !rejected || noticed.has(change.order_id)) return;
	noticed.add(change.order_id);
	const reason = rejectLabel(rejected.code);
	alerts.error(
		m.dash_manual_entry_rejected({ symbol: rejected.symbol, strategy: rejected.strategy, reason }),
		15
	);
}

// A socket notification invalidates the corresponding HTTP query. Requests
// are coalesced and their results can be discarded after an account change.
export function watchDashboard(
	topics: DashboardTopic[],
	refresh: (changed: ReadonlySet<DashboardTopic>, isCurrent: () => boolean) => Promise<void>,
	eventOnly: DashboardTopic[] = []
) {
	if (typeof window === 'undefined') return () => {};

	let current: BotAccount | undefined;
	let account: BotAccount | undefined;
	let ready = false;
	let generation = 0;
	let socket: WebSocket | undefined;
	let reconnect: ReturnType<typeof setTimeout> | undefined;
	let lastMessage = 0;
	let retry = 1000;
	let busy = false;
	let stopped = false;
	const pending = new Set<DashboardTopic>();

	function invalidate(changed: DashboardTopic[]) {
		for (const topic of changed) pending.add(topic);
		if (busy || !current || !pending.size) return;
		busy = true;
		const batch = new Set(pending);
		pending.clear();
		const started = generation;
		void Promise.resolve()
			.then(() => refresh(batch, () => generation === started))
			.catch((error) => {
				console.error('Dashboard refresh failed', error);
			})
			.finally(() => {
				busy = false;
				invalidate([]);
			});
	}

	function schedule() {
		reconnect = setTimeout(connect, retry);
		retry = Math.min(retry * 2, 30_000);
	}

	function connect() {
		if (!current || stopped) return;
		const target = current;
		let ws: WebSocket;
		try {
			const url = new URL(target.url.replace(/\/$/, '') + '/api/bot/ws', window.location.origin);
			url.protocol = url.protocol === 'https:' ? 'wss:' : 'ws:';
			url.searchParams.set('topics', topics.join(','));
			ws = new WebSocket(url, [
				'banbot.events.v1',
				'bearer.' + target.token,
				'account.' + protocolAccount(target.account)
			]);
		} catch {
			schedule();
			return;
		}
		socket = ws;
		const receive = dashboardReceiver(topics, eventOnly);
		lastMessage = Date.now();
		ws.onopen = () => {
			if (socket !== ws) return;
			retry = 1000;
			lastMessage = Date.now();
		};
		ws.onmessage = (event) => {
			if (socket !== ws) return;
			try {
				const frame = JSON.parse(event.data) as LiveFrame;
				if (frame.topic !== 'events') return;
				const changed = receive(frame.data);
				if (!changed) return;
				noticeRejected(frame.data as LiveEventsMessage);
				lastMessage = Date.now();
				invalidate(changed);
			} catch {
				// Invalid messages leave the polling fallback eligible.
			}
		};
		ws.onerror = () => ws.close();
		ws.onclose = () => {
			if (socket !== ws) return;
			socket = undefined;
			schedule();
		};
	}

	function update() {
		const next = ready && account?.account && account.token ? account : undefined;
		if (
			current?.url === next?.url &&
			current?.account === next?.account &&
			current?.token === next?.token
		)
			return;
		generation++;
		pending.clear();
		clearTimeout(reconnect);
		const previous = socket;
		socket = undefined;
		previous?.close();
		current = next;
		retry = 1000;
		if (current) {
			invalidate(topics);
			connect();
		}
	}

	const unwatchAccount = acc.subscribe((value) => {
		account = value;
		update();
	});
	const unwatchSite = site.subscribe((value) => {
		ready = value.apiReady;
		update();
	});
	const poll = setInterval(() => {
		if (socket && Date.now() - lastMessage > 35_000) socket.close();
		if (!socket || socket.readyState !== WebSocket.OPEN) invalidate(topics);
	}, 5000);
	return () => {
		stopped = true;
		generation++;
		current = undefined;
		pending.clear();
		unwatchAccount();
		unwatchSite();
		clearInterval(poll);
		clearTimeout(reconnect);
		const previous = socket;
		socket = undefined;
		previous?.close();
	};
}
