import { get } from 'svelte/store';
import { getAccApi, postAccApi } from '$lib/netio';
import { acc } from '$lib/dash/store';
import type { LivePushAdvicePostureInput } from '$lib/api.gen';

export const getStatus = () => getAccApi('/advice/status');
export const listDecisions = (query: Record<string, string | number>) =>
	getAccApi('/advice/decisions', query);
export const getDecision = (id: string) => getAccApi('/advice/decisions', { id });
export const getScore = (query: Record<string, string>) => getAccApi('/advice/score', query);
export const pushPosture = (body: LivePushAdvicePostureInput) =>
	postAccApi('/advice/posture', body as unknown as Record<string, unknown>);

/** Downloads the JSONL recording of the selected account; returns an error message, '' on success. */
export async function downloadExport(failed: string): Promise<string> {
	const account = { ...get(acc) };
	try {
		const rsp = await fetch(`${account.url}/api/bot/advice/export`, {
			headers: { 'X-Account': account.account, 'X-Authorization': 'Bearer ' + account.token }
		});
		if (!rsp.ok) {
			const body = await rsp.json().catch(() => null);
			return body?.error?.message ?? `${failed} (${rsp.status})`;
		}
		const url = URL.createObjectURL(await rsp.blob());
		const link = document.createElement('a');
		link.href = url;
		link.download = 'advice.jsonl';
		link.click();
		setTimeout(() => URL.revokeObjectURL(url), 0);
		return '';
	} catch {
		return failed;
	}
}
