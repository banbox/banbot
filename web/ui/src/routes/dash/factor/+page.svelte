<script lang="ts">
	import { acc } from '$lib/dash/store';
	import { fmtDateStr } from '$lib/dateutil';
	import * as m from '$lib/paraglide/messages.js';
	import { getFactorState, type FactorState } from '$lib/results/live-api';
	import { site } from '$lib/stores/site';
	import { displayTimezone } from '$lib/stores/timezone';

	let factor = $state<FactorState & { hub?: boolean }>();
	let error = $state('');
	let loading = $state(false);
	let refresh = $state(0);
	const account = $derived($site.apiReady && $acc.token ? $acc.id : '');

	$effect(() => {
		factor = undefined;
		error = '';
		loading = false;
		void refresh;
		if (!account) return;
		let active = true;
		loading = true;
		getFactorState().then(
			(result) => {
				if (!active) return;
				factor = result;
				loading = false;
			},
			(err: Error) => {
				if (!active) return;
				error = err.message;
				loading = false;
			}
		);
		return () => { active = false; };
	});
</script>

<div class="min-w-0 space-y-5 p-5">
	<header class="flex flex-wrap items-center justify-between gap-3">
		<h1 class="text-xl font-semibold">{m.factor_title()}</h1>
		<button class="btn btn-sm" disabled={loading || !account} onclick={() => refresh++}>{m.refresh()}</button>
	</header>
	{#if loading}<p role="status">{m.factor_loading()}</p>
	{:else if error}<p role="alert" class="text-error">{error}</p>
	{:else if !factor?.enabled}<p>{m.factor_not_available()}</p>
	{:else}
		<dl class="grid gap-4 border-y border-base-300 py-3 sm:grid-cols-2">
			<div>
				<dt class="text-sm text-base-content/70">{m.factor_rebalance()}</dt>
				<dd>{factor.rebalance_ms ? fmtDateStr(factor.rebalance_ms, undefined, $displayTimezone) : '—'}</dd>
			</div>
			<div>
				<dt class="text-sm text-base-content/70">{m.factor_pair_state()}</dt>
				<dd>— <span class="text-sm text-base-content/70">{m.factor_pair_unavailable()}</span></dd>
			</div>
		</dl>
		{#if factor.hub}<p class="text-sm text-base-content/70">{m.exec_hub_credentials()}</p>{/if}
		{#if !factor.ledger_ready}<p role="status" class="text-warning">{m.factor_ledger_unavailable()}</p>{/if}
		{#if factor.positions.length}
			<div class="max-h-[75vh] overflow-auto">
				<table class="table table-sm table-pin-rows">
					<thead><tr><th>{m.result_strategy_id()}</th><th>{m.factor_instrument()}</th><th>SID</th><th class="text-right">{m.factor_target_steps()}</th><th class="text-right">{m.factor_actual_steps()}</th><th class="text-right">{m.factor_delta_steps()}</th></tr></thead>
					<tbody>
						{#each factor.positions as row (JSON.stringify([row.strategy, row.instrument, row.sid]))}
							<tr><td>{row.strategy}</td><td>{row.instrument}</td><td>{row.sid}</td><td class="text-right font-mono">{row.target_steps ?? '—'}</td><td class="text-right font-mono">{row.actual_steps ?? '—'}</td><td class="text-right font-mono" class:text-warning={row.delta_steps !== null && row.delta_steps !== '0'}>{row.delta_steps ?? '—'}</td></tr>
						{/each}
					</tbody>
				</table>
			</div>
		{:else}<p>{m.factor_no_positions()}</p>{/if}
	{/if}
</div>
