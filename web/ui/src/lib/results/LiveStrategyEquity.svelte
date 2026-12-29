<script lang="ts">
	import { untrack } from 'svelte';
	import { acc } from '$lib/dash/store';
	import { site } from '$lib/stores/site';
	import { getAccApi } from '$lib/netio';
	import SharedHistory from '$lib/dash/SharedHistory.svelte';
	import StrategyEquity from './StrategyEquity.svelte';

	// Live / paper account: GET /api/bot/strategy_equity for the selected account; reloads when the account or the
	// range changes and drops the answer of a request that is no longer current.
	let { startMS, endMS }: { startMS?: number; endMS?: number } = $props();

	let block = $state.raw<unknown>(undefined);
	let loading = $state(false);
	let failed = $state(false);
	let seq = 0;

	// derived values only change when their text changes: the site store is also set on every request
	const ready = $derived($site.apiReady && !!$acc.account);
	const account = $derived(`${$acc.url}|${$acc.account}|${$acc.token}`);
	$effect(() => {
		if (!ready) return;
		void account;
		const range = { start_ms: startMS || undefined, end_ms: endMS || undefined };
		untrack(() => void load(range));
	});

	async function load(range: { start_ms?: number; end_ms?: number }) {
		const request = ++seq;
		block = undefined;
		failed = false;
		loading = true;
		const rsp = await getAccApi('/strategy_equity', range);
		if (request !== seq) return;
		loading = false;
		if (rsp.code !== 200) {
			failed = true;
			return;
		}
		block = rsp;
	}
</script>

<SharedHistory
	show={(block as { history_shared_across_accounts?: boolean })?.history_shared_across_accounts}
/>
<StrategyEquity {block} {loading} {failed} />
