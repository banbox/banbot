<script lang="ts">
	import Chart from '$lib/kline/Chart.svelte';
	import SetupRequired from '$lib/dev/SetupRequired.svelte';
	import { getApi } from '$lib/netio';
	import { writable } from 'svelte/store';
	import { persisted } from 'svelte-persisted-store';
	import { ChartCtx, ChartSave } from '$lib/kline/chart';
	import { site } from '$lib/stores/site';
	import { browser, dev } from '$app/env';
	import { page } from '$app/state';
	import * as m from '$lib/paraglide/messages.js';
	import { readDiagnostics } from '$lib/dash/diagnostics';

	site.update((s) => {
		if (dev) {
			s.apiHost = 'http://localhost:8000';
		}
		s.apiReady = true;
		return s;
	});

	const kcCtx = writable<ChartCtx>(new ChartCtx());
	let saveRaw = new ChartSave();
	saveRaw.key = 'chart';
	const kcSave = persisted(saveRaw.key, saveRaw);
	let kc = $state<Chart>();

	// the chart's APIs do not exist on a setup-only server
	let setup = $state<'checking' | 'required' | 'done'>('checking');
	void (
		browser &&
		getApi('/dev/setup/mode').then((rsp) => {
			setup = rsp.code === 200 && rsp.setup_only ? 'required' : 'done';
		})
	);
	const deepLink = browser ? readDiagnostics(page.url.searchParams) : undefined;
</script>

<!-- 独立 K 线页：没有外壳，图表工作区铺满整个视口 -->
<svelte:head><title>{m.kline()} · Banbot</title></svelte:head>

<main class="flex h-dvh min-h-80 flex-col bg-base-100">
	<h1 class="sr-only">{m.kline()}</h1>
	{#if setup === 'required'}
		<SetupRequired />
	{:else if setup === 'done'}
		<Chart bind:this={kc} ctx={kcCtx} save={kcSave} autoLoad={true} {deepLink} homeLink={true} />
	{/if}
</main>
