import { writable } from 'svelte/store';

/** Approvals of AI clients waiting for a decision, shown on the navigation entry that leads to them. */
export const pendingConfirms = writable(0);

export const countPending = (items?: { status: string }[] | null) =>
	(items ?? []).filter((item) => item.status === 'pending').length;
