<script lang="ts">
	import { acc } from '$lib/dash/store';
	import { fmtDateStr } from '$lib/dateutil';
	import * as m from '$lib/paraglide/messages.js';
	import { getFactorState, type FactorState } from '$lib/results/live-api';
	import { site } from '$lib/stores/site';
	import { displayTimezone } from '$lib/stores/timezone';
	import FactorPositions from '$lib/dash/FactorPositions.svelte';

	let factor = $state<FactorState>();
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
		</dl>
		{#if factor.hub}<p class="text-sm text-base-content/70">{m.exec_hub_credentials()}</p>{/if}
		{#if !factor.ledger_ready}<p role="status" class="text-warning">{m.factor_ledger_unavailable()}</p>{/if}
		<FactorPositions positions={factor.positions} />
		<section class="space-y-2">
			<h2 class="text-base font-semibold">{m.factor_pair_state()}</h2>
			{#each factor.pair_states ?? [] as strategy (strategy.strategy)}
				<h3 class="text-sm font-medium">{strategy.strategy}</h3>
				{#if !strategy.available}
					<p class="text-sm text-base-content/70">{m.factor_pair_unavailable()}</p>
				{:else if strategy.pairs?.length}
					<div class="overflow-auto">
						<table class="table table-sm">
							<thead><tr><th>{m.factor_pair_members()}</th><th>{m.factor_model_position()}</th><th>{m.status()}</th></tr></thead>
							<tbody>
								{#each strategy.pairs as pair (JSON.stringify([pair.kind, pair.id]))}
									<tr>
										<td>{pair.symbols.join(' · ')}</td>
										<td>{pair.position > 0 ? m.factor_pair_long() : pair.position < 0 ? m.factor_pair_short() : m.factor_pair_flat()}</td>
										<td>
											{#if pair.unavailable_leg}{m.factor_pair_missing_leg({symbol: pair.unavailable_leg})}
											{:else if pair.exit_only}{m.factor_pair_exit_only()}
											{:else}—{/if}
										</td>
									</tr>
								{/each}
							</tbody>
						</table>
					</div>
				{:else}
					<p class="text-sm text-base-content/70">{m.factor_no_pairs()}</p>
				{/if}
			{:else}
				<p class="text-sm text-base-content/70">{m.factor_pair_unavailable()}</p>
			{/each}
		</section>
	{/if}
</div>
