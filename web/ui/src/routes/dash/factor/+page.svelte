<script lang="ts">
	import { acc } from '$lib/dash/store';
	import { fmtDateStr } from '$lib/dateutil';
	import * as m from '$lib/paraglide/messages.js';
	import { getFactorState, type FactorState } from '$lib/results/live-api';
	import { site } from '$lib/stores/site';
	import { displayTimezone } from '$lib/stores/timezone';
	import FactorPositions from '$lib/dash/FactorPositions.svelte';
	import Icon from '$lib/Icon.svelte';
	import { EmptyState, PageHeader, Panel, Kpi, Notice, Skeleton, Tip } from '$lib/ui';
	import { localizeHref } from '$lib/paraglide/runtime';

	let factor = $state<FactorState>();
	let error = $state('');
	let loading = $state(false);
	let refresh = $state(0);
	const account = $derived($site.apiReady && $acc.token ? $acc.id : '');
	const deviations = $derived(
		factor?.positions.filter((row) => row.delta_steps !== null && row.delta_steps !== '0').length ??
			0
	);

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
			{#if factor?.hub}<Tip text={m.exec_hub_credentials()} />{/if}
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
		<div role="status" aria-label={m.factor_loading()}>
			<Skeleton variant="kpis" count={4} />
		</div>
	{:else if error}
		<Panel>
			<EmptyState tone="error" icon="alert" title={error}>
				<button class="btn btn-sm" disabled={!account} onclick={() => refresh++}
					>{m.refresh()}</button
				>
			</EmptyState>
		</Panel>
	{:else if !factor?.enabled}
		<Panel>
			<EmptyState
				icon="flask"
				title={m.factor_not_available()}
				description={m.factor_not_available_desc()}
			>
				<a class="btn btn-sm" href={localizeHref('/dash/setting')}>{m.go_settings()}</a>
			</EmptyState>
		</Panel>
	{:else}
		<div class="bb-kpis">
			<Kpi
				compact
				label={m.factor_rebalance()}
				value={factor.rebalance_ms
					? fmtDateStr(factor.rebalance_ms, undefined, $displayTimezone)
					: '-'}
			/>
			<Kpi label={m.hold_pos()} value={factor.positions.length} />
			<Kpi
				label={m.factor_deviations()}
				value={deviations}
				tone={deviations > 0 ? 'warn' : 'ok'}
				hint={m.factor_delta_steps()}
			/>
			<Kpi
				compact
				label={m.factor_ledger()}
				value={factor.ledger_ready ? m.factor_ledger_ok() : m.live_error()}
				tone={factor.ledger_ready ? 'ok' : 'warn'}
			/>
		</div>
		{#if !factor.ledger_ready}
			<Notice tone="warn" compact>{m.factor_ledger_unavailable()}</Notice>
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
											<td>
												<span
													class="badge badge-soft badge-sm {pair.position > 0
														? 'badge-success'
														: pair.position < 0
															? 'badge-error'
															: 'badge-ghost'}"
													>{pair.position > 0
														? m.factor_pair_long()
														: pair.position < 0
															? m.factor_pair_short()
															: m.factor_pair_flat()}</span
												>
											</td>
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
