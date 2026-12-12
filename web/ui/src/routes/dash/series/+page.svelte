<script lang="ts">
	import SeriesViewer from '$lib/series/SeriesViewer.svelte';
	import { getAccApi } from '$lib/netio';
	import { acc } from '$lib/dash/store';
	import { page } from '$app/state';
	import { untrack } from 'svelte';
	import * as m from '$lib/paraglide/messages';
	import DiagnosticLinks from '$lib/dash/DiagnosticLinks.svelte';
	import DiagnosticError from '$lib/dash/DiagnosticError.svelte';
	import {
		diagnosticFailure,
		readDiagnostics,
		type DiagnosticContext
	} from '$lib/dash/diagnostics';
	import type { SymbolView } from '$lib/dev/common';
	import Icon from '$lib/Icon.svelte';

	const linked = $derived(
		readDiagnostics(typeof window !== 'undefined' ? page.url.searchParams : new URLSearchParams())
	);
	let symbols = $state.raw<Record<string, SymbolView>>();
	let error = $state<ReturnType<typeof diagnosticFailure>>();
	let lookingUp = $state(false);
	let selection = $state<DiagnosticContext>();
	const sid = $derived(
		linked.sid ??
			(linked.pair && symbols && Object.hasOwn(symbols, linked.pair)
				? symbols[linked.pair].sid
				: undefined)
	);

	$effect(() => {
		const context = linked;
		const account = $acc;
		selection = undefined;
		symbols = undefined;
		error = undefined;
		lookingUp = Boolean(account.token && context.pair && !context.sid);
		if (!account.token) return;
		let active = true;
		untrack(
			() =>
				void getAccApi('/exs_map').then((result) => {
					if (!active) return;
					lookingUp = false;
					if (result.code === 200) symbols = result.symbols ?? {};
					else error = diagnosticFailure(result.code, result.msg);
				})
		);
		return () => {
			active = false;
		};
	});

	function useSelection(query: { sid: number; tf: string; start_ms: number; end_ms: number }) {
		const pair =
			query.sid === sid
				? linked.pair
				: Object.values(symbols ?? {}).find((item) => item.sid === query.sid)?.symbol;
		selection = {
			...query,
			pair,
			order_id: query.sid === sid ? linked.order_id : undefined,
			strategy: query.sid === sid ? linked.strategy : undefined
		};
	}
</script>

{#snippet links()}
	{#if $acc.token}<DiagnosticLinks current="series" {selection} />{/if}
	{#if linked.pair && !sid}
		<div class="mt-2">
			{#if error}<DiagnosticError state={error} />
			{:else}
				<p class="flex items-start gap-1.5 text-[0.8125rem] text-warning" role="status">
					<Icon name="alert" class="mt-0.5 size-4 shrink-0" />
					<span class="min-w-0 wrap-anywhere">{linked.pair}: {m.diag_symbol_unavailable()}</span>
				</p>
			{/if}
		</div>
	{/if}
{/snippet}

{#if lookingUp}
	<p class="flex items-center gap-2 px-3 py-4 text-[0.8125rem] bb-muted md:px-6" role="status">
		<span class="loading loading-spinner loading-xs" aria-hidden="true"></span>{m.loading()}
	</p>
{:else}
	{#key JSON.stringify( [$acc.id, $acc.token, typeof window !== 'undefined' ? page.url.search : '', sid] )}
		<SeriesViewer
			request={getAccApi}
			initial={{ sid, tf: linked.tf, start_ms: linked.start_ms, end_ms: linked.end_ms }}
			onQuery={useSelection}
			below={$acc.token || (linked.pair && !sid) ? links : undefined}
		/>
	{/key}
{/if}
