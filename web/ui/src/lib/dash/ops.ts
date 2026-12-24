import { getAccApi, postAccApi } from '$lib/netio';

export interface JobIdentity {
	pair: string;
	tf: string;
	strategy: string;
}

export interface JobParam {
	name: string;
	value: number;
	min: number;
	max: number;
	integer: boolean;
}

export interface JobControl extends JobIdentity {
	enabled: boolean;
	can_toggle: boolean;
	can_edit: boolean;
	params: JobParam[];
}

export interface AuditRecord {
	time_ms: number;
	source: string;
	actor: string;
	action: string;
	status: string;
	order_id?: number;
	job?: JobIdentity;
	parameters?: string[];
	enabled?: boolean;
	side?: string;
	cost?: number;
	until_ms?: number;
	error_code?: number;
	close_num?: number;
	fail_num?: number;
	script?: string;
	advice?: {
		policy: string;
		instrument: string;
		decision_id?: string;
		verdict?: { action?: string; ratio?: number };
	};
}

export const liveActions = [
	'force_enter',
	'set_job_params',
	'set_job_enabled',
	'set_entry_pause'
] as const;

export function jobKey(job: JobIdentity) {
	return JSON.stringify([job.pair, job.tf, job.strategy]);
}

export function getOps() {
	return getAccApi('/ops');
}

export interface McpCall {
	at_ms: number;
	tool: string;
	level: string;
	class: string;
	key_id?: string;
	client: string;
	outcome: string;
	error?: string;
	duration_ms: number;
}

export function mcpCalls(filters: {
	from_ms?: number;
	to_ms?: number;
	limit?: number;
	cursor?: string;
}) {
	return getAccApi('/mcp_calls', filters);
}

export function remoteAudit(filters: {
	source: string;
	actor: string;
	action: string;
	limit?: number;
	from_ms?: number;
	to_ms?: number;
	cursor?: string;
}) {
	return getAccApi('/remote_audit', filters);
}

export function remoteKey() {
	return Array.from(crypto.getRandomValues(new Uint8Array(16)), (n) =>
		n.toString(16).padStart(2, '0')
	).join('');
}

export function runLiveAction(
	action: (typeof liveActions)[number],
	data: Record<string, unknown>,
	key: string
) {
	return postAccApi(`/${action}`, { ...data, idempotency_key: key });
}
