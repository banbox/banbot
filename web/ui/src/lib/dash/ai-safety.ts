import { get, writable } from 'svelte/store';
import { getAccApi, postAccApi, type ApiResult } from '$lib/netio';
import { acc } from './store';
import { canResumeAccountRequest } from './request-account';
import {
	readApprovalRule,
	type ApprovalRulesView,
	type KillSwitchView,
	type PreAuthRule,
	type ScriptProposalLite
} from './ai-safety-logic';

export type KillSwitchState = { data?: KillSwitchView; code?: number };
/** undefined: not loaded yet; data missing: the request failed (code tells why). */
export const killSwitch = writable<KillSwitchState | undefined>(undefined);
let killRequest = 0;

function readKill(response: ApiResult): KillSwitchView | undefined {
	return response.code === 200 && typeof response.on === 'boolean'
		? {
				on: response.on,
				reason: String(response.reason ?? ''),
				by: String(response.by ?? ''),
				at_ms: Number(response.at_ms ?? 0),
				can_trip: response.can_trip === true,
				can_reset: response.can_reset === true,
				block_marker: response.block_marker === true,
				approvals_enabled: response.approvals_enabled === true,
				real_account: response.real_account === true
			}
		: undefined;
}

export function resetKillSwitch() {
	killRequest++;
	killSwitch.set(undefined);
}

export async function refreshKillSwitch() {
	const request = ++killRequest;
	const account = { ...get(acc) };
	const response = await getAccApi('/kill_switch');
	if (request !== killRequest || !canResumeAccountRequest(false, account, get(acc))) return;
	killSwitch.set({ data: readKill(response), code: response.code });
}

/** Trip: any writer. Reset: admin with the password. Returns the HTTP code and updates the shared state. */
export async function postKillSwitch(
	action: 'trip' | 'reset',
	body: { reason?: string; password?: string }
) {
	const account = { ...get(acc) };
	const response = await postAccApi('/kill_switch', { action, ...body });
	const data = readKill(response);
	if (data && canResumeAccountRequest(false, account, get(acc))) {
		killRequest++;
		killSwitch.set({ data, code: 200 });
	}
	return { code: response.code, msg: response.msg ?? '', data };
}

const POLL_MS = 20_000;

/**
 * Keeps the kill switch state fresh for the dashboard shell: one request every 20s while the tab is visible,
 * an immediate one when it becomes visible or focused again. Stops by itself when the backend has no such API.
 */
export function watchKillSwitch(): () => void {
	if (typeof document === 'undefined') return () => {};
	let stopped = false;
	let timer: ReturnType<typeof setTimeout> | undefined;
	const tick = async () => {
		timer = undefined;
		if (stopped || document.hidden) return;
		await refreshKillSwitch();
		const state = get(killSwitch);
		if (stopped || state?.code === 404) return;
		timer = setTimeout(tick, POLL_MS);
	};
	const wake = () => {
		if (stopped || document.hidden) return;
		if (timer) clearTimeout(timer);
		void tick();
	};
	document.addEventListener('visibilitychange', wake);
	window.addEventListener('focus', wake);
	void tick();
	return () => {
		stopped = true;
		if (timer) clearTimeout(timer);
		document.removeEventListener('visibilitychange', wake);
		window.removeEventListener('focus', wake);
	};
}

// ---- script pre-authorization -------------------------------------------------------------

export type PreAuthList = {
	enabled: boolean;
	real_account: boolean;
	can_create: boolean;
	items: PreAuthRule[];
	latched: boolean;
	paused: boolean;
	max_valid_hours: number;
};

export async function getPreAuth(): Promise<{ code: number; data?: PreAuthList }> {
	const r = await getAccApi('/script_preauth', { include_inactive: 1 });
	if (r.code !== 200) return { code: r.code };
	return {
		code: 200,
		data: {
			enabled: r.enabled === true,
			real_account: r.real_account === true,
			can_create: r.can_create === true,
			items: Array.isArray(r.items) ? r.items : [],
			latched: r.latched === true,
			paused: r.paused === true,
			max_valid_hours: typeof r.max_valid_hours === 'number' ? r.max_valid_hours : 168
		}
	};
}

export const createPreAuth = (body: Record<string, unknown>) => postAccApi('/script_preauth', body);
export const revokePreAuth = (id: string) => postAccApi('/script_preauth/revoke', { id });
export const resumeScriptTrading = (password: string) =>
	postAccApi('/script_preauth/resume', { password });

export type ScriptProposal = ScriptProposalLite & {
	account?: string;
	/** Set when an AI client proposed it with a paired key. */
	key?: { id: string; label?: string; owner?: string };
	reasons?: string[];
	hints?: string[];
	note?: string;
	symbols?: string[];
	timeframes?: string[];
	cron?: string;
	capabilities?: string[];
	valid_hours?: number;
	created_at_ms?: number;
	rule?: {
		script: string;
		symbols: string[];
		max_cost: number;
		daily_max_notional: number;
		daily_max_count: number;
		reduce_only: boolean;
		carrier?: string;
	};
	version?: number;
	/** Slot of the script under change: only signal scripts are limited by symbols. */
	slot?: string;
	subs?: string[];
};
export type ScriptProposalList = {
	items: ScriptProposal[];
	pending_count: number;
	can_approve: boolean;
	ttl_seconds: number;
};

export async function getScriptProposals(): Promise<{ code: number; data?: ScriptProposalList }> {
	const r = await getAccApi('/script_approvals');
	if (r.code !== 200) return { code: r.code };
	return {
		code: 200,
		data: {
			items: Array.isArray(r.items) ? r.items : [],
			pending_count: Number(r.pending_count ?? 0),
			can_approve: r.can_approve === true,
			ttl_seconds: Number(r.ttl_seconds ?? 0)
		}
	};
}

export const approveScriptProposal = (id: string, password: string) =>
	postAccApi('/script_approvals/approve', { id, password });
export const rejectScriptProposal = (id: string) => postAccApi('/script_approvals/reject', { id });

export type ScriptChoice = { name: string; version: number; hash: string; active: boolean };

/** Scripts a rule can be written for: the active version when there is one, else the newest. */
export async function listScriptChoices(): Promise<{ code: number; items: ScriptChoice[] }> {
	const r = await getAccApi('/script/list');
	if (r.code !== 200) return { code: r.code, items: [] };
	const rows = Array.isArray(r.data) ? r.data : Array.isArray(r.items) ? r.items : [];
	const items: ScriptChoice[] = [];
	for (const row of rows) {
		if (!row || typeof row.name !== 'string') continue;
		const active = row.active && typeof row.active.hash === 'string' ? row.active : undefined;
		const hash = active?.hash ?? row.hash;
		if (typeof hash !== 'string' || !hash) continue;
		items.push({ name: row.name, version: active?.version ?? row.version, hash, active: !!active });
	}
	return { code: 200, items };
}

// ---- approval rules (read-only, defined in the config file) -------------------------------------

export async function getApprovalRules(): Promise<{ code: number; data?: ApprovalRulesView }> {
	const r = await getAccApi('/approval_rules');
	if (r.code !== 200 || !Array.isArray(r.rules)) return { code: r.code };
	return {
		code: 200,
		data: {
			account: String(r.account ?? ''),
			real_account: r.real_account === true,
			approvals_enabled: r.approvals_enabled === true,
			kill_switch: r.kill_switch === true,
			slippage_buffer: Number(r.slippage_buffer ?? 0),
			ttl_seconds: Number(r.ttl_seconds ?? 0),
			window_seconds: Number(r.window_seconds ?? 0),
			rules: r.rules.map(readApprovalRule)
		}
	};
}
