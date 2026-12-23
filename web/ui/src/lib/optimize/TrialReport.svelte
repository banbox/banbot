<script lang="ts">
	import { onMount } from 'svelte';
	import { resolve } from '$app/paths';
	import * as m from '$lib/paraglide/messages.js';
	import { localizeHref } from '$lib/paraglide/runtime';
	import { researchTaskID, trialSearch } from '$lib/backtest/research';
	import { getTrialDetail, getTrials, type Results } from './api';
	import RunProvenance from '$lib/backtest/RunProvenance.svelte';
	import { trialWindows } from '$lib/backtest/provenance';
	import { equityPoints, type Curve } from '$lib/results/research';
	import ResearchChart from '$lib/results/ResearchChart.svelte';
	import Icon from '$lib/Icon.svelte';
	import { PageHeader, Panel, EmptyState, Kpi, Skeleton, Disclosure, CopyButton } from '$lib/ui';
	import { fmtNum } from '$lib/format';

	let { optimization, trial }: { optimization: string; trial: string } = $props();
	let detail = $state<(Curve & Record<string, unknown>) | null>(null);
	let error = $state('');
	let loading = $state(true);
	let results = $state.raw<Results>();
	let fetchingWindows = $state(true);
	let lookupFailed = $state(false);
	const row = $derived(results?.trials.find((entry) => entry.id === trial));
	const windows = $derived(row && results ? trialWindows(row, results.windows) : {});
	const points = $derived(equityPoints(detail));
	const fields = [
		['totProfitPct', m.profit_rate, '%'],
		['showDrawDownPct', m.max_drawdown, '%'],
		['orderNum', m.order_num, ''],
		['sharpeRatio', m.sharpe_ratio, ''],
		['totFee', m.tot_fee, '']
	] as const;
	onMount(() => {
		const id = Number(optimization);
		void getTrials(id).then((response) => {
			if (response.code === 200 && response.data) results = response.data;
			else lookupFailed = true;
			fetchingWindows = false;
		});
		void getTrialDetail(id, trial).then((response) => {
			if (response.code === 200 && response.data) detail = response.data;
			else error = response.msg || m.bt_request_failed();
			loading = false;
		});
	});
</script>

<div class="bb-page bb-page-mid">
	<PageHeader
		title={m.research_trial_report()}
		description={detail ? m.research_trial_scope() : undefined}
		backHref={localizeHref(`/optimize?id=${encodeURIComponent(optimization)}`)}
		backLabel={m.opt_workbench()}
	>
		{#snippet meta()}
			<span class="bb-muted font-mono text-xs">{trial}</span>
		{/snippet}
		{#snippet actions()}
			{#if researchTaskID(optimization)}
				<a
					class="btn btn-sm btn-ghost"
					href={localizeHref(`${resolve('/(dev)/tasks')}?id=${optimization}`)}
					>{m.research_source_task({ id: optimization })}</a
				>
			{/if}
			<a
				class="btn btn-sm btn-primary"
				href={localizeHref(`/backtest/new?${trialSearch(optimization, trial)}`)}
			>
				{m.research_trial_new()}<Icon name="arrow-right" class="size-4" />
			</a>
		{/snippet}
	</PageHeader>

	{#if error}
		<Panel>
			<EmptyState tone="error" title={error}>
				<a
					class="btn btn-sm"
					href={localizeHref(`/optimize?id=${encodeURIComponent(optimization)}`)}>{m.back()}</a
				>
			</EmptyState>
		</Panel>
	{/if}

	{#if loading}
		<Skeleton variant="kpis" count={fields.length} />
	{:else if detail}
		<div class="bb-kpis">
			{#each fields as [key, label, unit] (key)}
				<Kpi
					label={label()}
					trend={key === 'totProfitPct' &&
					!detail.returnUnavailable &&
					typeof detail[key] === 'number'
						? (detail[key] as number)
						: undefined}
					value={typeof detail[key] === 'number' &&
					!(key === 'totProfitPct' && detail.returnUnavailable)
						? fmtNum(detail[key] as number, { digits: 3 }) + unit
						: '-'}
				/>
			{/each}
		</div>
	{/if}

	{#if detail}
		{#if points.length >= 2}
			<Panel title={m.bt_assets()}>
				<ResearchChart
					label={m.bt_assets()}
					lines={[{ label: m.bt_assets(), points }]}
					bounds={[points[0][0], points.at(-1)![0]]}
				/>
			</Panel>
		{/if}
		<Panel>
			<details>
				<summary class="cursor-pointer text-sm font-semibold">{m.opt_details()}</summary>
				<CopyButton text={() => JSON.stringify(detail, null, 2)} size="xs" class="mt-1" />
				<pre class="mt-2 max-h-96 overflow-auto rounded bg-base-200 p-3 text-xs">{JSON.stringify(
						detail,
						null,
						2
					)}</pre>
			</details>
		</Panel>
	{/if}
	<Disclosure variant="panel" title={m.u5_provenance_title()}>
		<RunProvenance
			source={detail
				? m.u5_provenance_trial_detail()
				: row
					? m.u5_provenance_trial_row()
					: undefined}
			{...windows}
			loading={fetchingWindows || loading}
			{lookupFailed}
		/>
		{#if row}
			<p class="mt-3 break-words border-t border-base-300 pt-3 text-sm tabular-nums">
				<span class="bb-muted mr-2">{m.u5_provenance_parameters()}</span>
				{Object.entries(row.params)
					.map(([name, value]) => `${name}=${value}`)
					.join(', ') || m.u5_provenance_missing()}
			</p>
		{/if}
	</Disclosure>
</div>
