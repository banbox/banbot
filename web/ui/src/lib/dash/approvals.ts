import { get, writable } from 'svelte/store';
import { getAccApi, postAccApi } from '$lib/netio';
import { acc } from './store';
import { canResumeAccountRequest } from './request-account';
import type { ApprovalReconciliation } from './approval-reconciliation';

type Target = {
	order_id?: number | string;
	pair?: string;
	strategy?: string;
};

export type Approval = {
	id: string;
	node: string;
	account: string;
	action: string;
	applicant: string;
	approver?: string;
	status:
		| 'pending'
		| 'rejected'
		| 'expired'
		| 'stale'
		| 'dispatching'
		| 'succeeded'
		| 'failed'
		| 'partial'
		| 'unknown';
	created_at_ms: number;
	expires_at_ms: number;
	approved_at_ms?: number;
	dispatched_at_ms?: number;
	completed_at_ms?: number;
	preview: {
		parameters: Record<string, unknown>;
		targets: (Target & {
			timeframe?: string;
			notional?: number;
			currency?: string;
			state?: string;
		})[];
		notional: Record<string, number>;
	};
	result?: {
		submitted?: boolean | number;
		close_count?: number;
		failed_count?: number;
		entry_until_ms?: number;
		targets?: (Target & { status: string })[];
	};
	evidence?: { command_id: string; order_id?: number | string; status: string }[];
	reconciliation?: ApprovalReconciliation;
	reason?: string;
	/** Stable machine code of `reason` (see ai-safety-logic REASON_CODES); older servers omit it. */
	reason_code?: string;
	rule_ref?: string | null;
	daily_used?: { notional?: Record<string, number>; calls?: number };
	daily_limit?: { notional?: Record<string, number> | null; calls?: number | null } | null;
};

type ApprovalList = {
	enabled: boolean;
	can_approve: boolean;
	can_verify: boolean;
	pending_count: number;
	items: Approval[];
	real_account: boolean;
	kill_switch?: { on: boolean; reason: string; by: string; at_ms: number };
};
export type ApprovalDecision = 'approve' | 'reject' | 'verify';

export const approvalList = writable<{ data?: ApprovalList } | undefined>(undefined);
let listRequest = 0;

export function resetApprovals() {
	listRequest++;
	approvalList.set(undefined);
}

export async function refreshApprovals() {
	const request = ++listRequest;
	const account = get(acc);
	const response = await getAccApi('/approvals');
	if (request !== listRequest || !canResumeAccountRequest(false, account, get(acc))) return;
	const { enabled, can_approve, can_verify, pending_count, items, real_account, kill_switch } =
		response;
	approvalList.set({
		data:
			response.code === 200 &&
			typeof enabled === 'boolean' &&
			typeof can_approve === 'boolean' &&
			typeof pending_count === 'number'
				? {
						enabled,
						can_approve,
						can_verify: can_verify === true,
						pending_count,
						items: Array.isArray(items) ? items : [],
						real_account: real_account === true,
						kill_switch:
							kill_switch && typeof kill_switch.on === 'boolean' ? kill_switch : undefined
					}
				: undefined
	});
}

export async function getApproval(id: string) {
	const response = await getAccApi('/approvals/' + id);
	return { code: response.code, item: readApproval(response, id) };
}

export async function decideApproval(id: string, decision: ApprovalDecision, password: string) {
	const response = await postAccApi(`/approvals/${id}/${decision}`, { password });
	return { code: response.code, msg: response.msg ?? '', item: readApproval(response, id) };
}

function readApproval(response: Awaited<ReturnType<typeof getAccApi>>, id: string) {
	return response.code === 200 && response.id === id && response.preview
		? (response as unknown as Approval)
		: undefined;
}
