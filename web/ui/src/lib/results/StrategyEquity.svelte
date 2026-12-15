<script lang="ts">
	import * as m from '$lib/paraglide/messages.js';
	import ResearchChart from './ResearchChart.svelte';
	import { equityLines, hasDays, readStrategyEquity, type EquityDimKey } from './strategy-equity';

	// The backend block (backtest detail.json `strategyEquity`, live/paper GET /api/bot/strategy_equity);
	// undefined when a report predates it.
	let {
		block,
		loading = false,
		failed = false
	}: { block: unknown; loading?: boolean; failed?: boolean } = $props();

	let dim = $state<EquityDimKey>('strategies');
	const view = $derived(readStrategyEquity(block));
	const lines = $derived(
		view && hasDays(view)
			? equityLines(view, dim, { account: m.se_account(), unattributed: m.se_unattributed() })
			: []
	);
	const bounds = $derived<[number, number]>(
		view && hasDays(view) ? [view.dates[0], view.dates[view.dates.length - 1]] : [0, 0]
	);
</script>

<div class="flex min-w-0 flex-col gap-3" data-testid="strategy-equity">
	{#if failed}
		<p class="text-xs text-error" role="alert">{m.se_load_failed()}</p>
	{:else if loading && !view}
		<p class="bb-muted text-[0.8125rem]" role="status">{m.loading()}</p>
	{:else if !view}
		<p class="bb-muted text-[0.8125rem]" role="status">{m.se_missing()}</p>
	{:else if lines.length === 0}
		<p class="bb-muted text-[0.8125rem]" role="status">{m.se_empty()}</p>
	{:else}
		<div class="join" role="group" aria-label={m.se_title()}>
			<button
				class="btn btn-xs join-item"
				class:btn-active={dim === 'strategies'}
				aria-pressed={dim === 'strategies'}
				type="button"
				onclick={() => (dim = 'strategies')}>{m.se_by_strategy()}</button
			>
			<button
				class="btn btn-xs join-item"
				class:btn-active={dim === 'markets'}
				aria-pressed={dim === 'markets'}
				type="button"
				onclick={() => (dim = 'markets')}>{m.se_by_market()}</button
			>
		</div>
		<ResearchChart label={m.se_title()} {lines} {bounds} />
		<p class="bb-subtle text-xs">
			{m.se_hint()}{view.currency ? ` (${view.currency})` : ''}
		</p>
	{/if}
</div>
