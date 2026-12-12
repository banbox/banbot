<script lang="ts">
	import { acc } from '$lib/dash/store';
	import { fmtDateStr } from '$lib/dateutil';
	import * as m from '$lib/paraglide/messages.js';
	import { getFactorState, type FactorState } from '$lib/results/live-api';
	import { site } from '$lib/stores/site';
	import { displayTimezone } from '$lib/stores/timezone';
	import FactorPositions from '$lib/dash/FactorPositions.svelte';
	import Icon from '$lib/Icon.svelte';
	import { EmptyState, PageHeader, Panel } from '$lib/ui';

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
		return () => {
			active = false;
		};
	});
</script>

<div class="bb-page">
	<PageHeader title={m.factor_title()}>
		{#snippet meta()}
			{#if factor?.enabled}
				<span class="text-[0.8125rem] bb-muted">
					{m.factor_rebalance()}: {factor.rebalance_ms
						? fmtDateStr(factor.rebalance_ms, undefined, $displayTimezone)
						: '-'}
				</span>
			{/if}
		{/snippet}
		{#snippet actions()}
			<button class="btn btn-sm" disabled={loading || !account} onclick={() => refresh++}>
				{#if loading}
					<span class="loading loading-spinner loading-xs" aria-hidden="true"></span>
				{:else}
					<Icon name="refresh" class="size-4" />
				{/if}
				{m.refresh()}
			</button>
		{/snippet}
	</PageHeader>

	{#if loading}
		<p class="flex items-center gap-2 text-sm bb-muted" role="status">
			<span class="loading loading-spinner loading-xs" aria-hidden="true"
			></span>{m.factor_loading()}
		</p>
	{:else if error}
		<Panel>
			<EmptyState tone="error" icon="alert" title={error}>
				<button class="btn btn-sm" disabled={!account} onclick={() => refresh++}
					>{m.refresh()}</button
				>
			</EmptyState>
		</Panel>
	{:else if !factor?.enabled}
		<Panel><EmptyState icon="flask" title={m.factor_not_available()} /></Panel>
	{:else}
		{#if factor.hub || !factor.ledger_ready}
			<div class="flex flex-col gap-1 text-[0.8125rem]">
				{#if factor.hub}<p class="bb-muted">{m.exec_hub_credentials()}</p>{/if}
				{#if !factor.ledger_ready}
					<p role="status" class="flex items-center gap-1.5 text-warning">
						<Icon name="alert" class="size-4 shrink-0" />{m.factor_ledger_unavailable()}
					</p>
				{/if}
			</div>
		{/if}

		<Panel title={m.hold_pos()} count={factor.positions.length || undefined} flush>
			{#if factor.positions.length}
				<FactorPositions positions={factor.positions} />
			{:else}
				<EmptyState title={m.factor_no_positions()} />
			{/if}
		</Panel>

		<Panel title={m.factor_pair_state()} flush>
			{#each factor.pair_states ?? [] as strategy (strategy.strategy)}
				<section class="bb-strategy">
					<h3 class="px-4 py-2 text-[0.8125rem] font-semibold wrap-anywhere">
						{strategy.strategy}
					</h3>
					{#if !strategy.available}
						<p class="px-4 pb-3 text-[0.8125rem] bb-muted">{m.factor_pair_unavailable()}</p>
					{:else if strategy.pairs?.length}
						<div class="bb-scroll-x overflow-x-auto">
							<table class="table table-sm">
								<thead
									><tr
										><th>{m.factor_pair_members()}</th><th>{m.factor_model_position()}</th><th
											>{m.status()}</th
										></tr
									></thead
								>
								<tbody>
									{#each strategy.pairs as pair (JSON.stringify([pair.kind, pair.id]))}
										<tr>
											<td class="font-medium">{pair.symbols.join(' · ')}</td>
											<td
												>{pair.position > 0
													? m.factor_pair_long()
													: pair.position < 0
														? m.factor_pair_short()
														: m.factor_pair_flat()}</td
											>
											<td>
												{#if pair.unavailable_leg}
													<span class="badge badge-soft badge-sm badge-error"
														>{m.factor_pair_missing_leg({ symbol: pair.unavailable_leg })}</span
													>
												{:else if pair.exit_only}
													<span class="badge badge-soft badge-sm badge-warning"
														>{m.factor_pair_exit_only()}</span
													>
												{:else}<span class="bb-subtle">-</span>{/if}
											</td>
										</tr>
									{/each}
								</tbody>
							</table>
						</div>
					{:else}
						<p class="px-4 pb-3 text-[0.8125rem] bb-muted">{m.factor_no_pairs()}</p>
					{/if}
				</section>
			{:else}
				<p class="px-4 py-3 text-[0.8125rem] bb-muted">{m.factor_pair_unavailable()}</p>
			{/each}
		</Panel>
	{/if}
</div>

<style>
	.bb-strategy + .bb-strategy {
		border-top: 1px solid var(--color-base-300);
	}
</style>
