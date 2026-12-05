<script lang="ts">
	import SeriesViewer from '$lib/series/SeriesViewer.svelte';
	import { getAccApi } from '$lib/netio';
	import { acc } from '$lib/dash/store';
	import { page } from '$app/state';
	import { untrack } from 'svelte';
	import * as m from '$lib/paraglide/messages';
	import DiagnosticLinks from '$lib/dash/DiagnosticLinks.svelte';
	import DiagnosticError from '$lib/dash/DiagnosticError.svelte';
	import { diagnosticFailure, readDiagnostics, type DiagnosticContext } from '$lib/dash/diagnostics';
	import type { ExSymbol } from '$lib/dev/common';

	const linked = $derived(readDiagnostics(typeof window !== 'undefined' ? page.url.searchParams : new URLSearchParams()));
	let symbols = $state.raw<Record<string, ExSymbol>>();
	let error = $state<ReturnType<typeof diagnosticFailure>>();
	let lookingUp = $state(false);
	let selection = $state<DiagnosticContext>();
	const sid = $derived(linked.sid ?? (linked.pair && symbols && Object.hasOwn(symbols, linked.pair)
		? symbols[linked.pair].id : undefined));

	$effect(() => {
		const context = linked;
		const account = $acc;
		selection = undefined;
		symbols = undefined;
		error = undefined;
		lookingUp = Boolean(account.token && context.pair && !context.sid);
		if (!account.token) return;
		let active = true;
		untrack(() => void getAccApi('/exs_map').then(result => {
			if (!active) return;
			lookingUp = false;
			if (result.code === 200) symbols = result.data ?? {};
			else error = diagnosticFailure(result.code, result.msg);
		}));
		return () => { active = false; };
	});

	function useSelection(query: { sid: number; tf: string; start_ms: number; end_ms: number }) {
		const pair = query.sid === sid ? linked.pair : Object.values(symbols ?? {}).find(item => item.id === query.sid)?.symbol;
		selection = { ...query, pair, order_id: query.sid === sid ? linked.order_id : undefined,
			strategy: query.sid === sid ? linked.strategy : undefined };
	}
</script>

<div class="px-4 pt-4"><DiagnosticLinks current="series" {selection} /></div>
{#if lookingUp}
	<p class="p-4 text-sm" role="status">{m.loading()}</p>
{:else}
	{#if linked.pair && !sid}
		<div class="px-4 pt-2">
			{#if error}<DiagnosticError state={error} />
			{:else}<p class="text-sm">{m.diag_symbol_unavailable()}</p>{/if}
		</div>
	{/if}
	{#key JSON.stringify([$acc.id, $acc.token, typeof window !== 'undefined' ? page.url.search : '', sid])}
		<SeriesViewer request={getAccApi} initial={{ sid, tf: linked.tf, start_ms: linked.start_ms, end_ms: linked.end_ms }}
			onQuery={useSelection} />
	{/key}
{/if}
