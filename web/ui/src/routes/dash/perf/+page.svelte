<script lang="ts">
	import SharedHistory from '$lib/dash/SharedHistory.svelte';
	import { displayTimezone } from '$lib/stores/timezone';
	import { tick, untrack } from 'svelte';
	import { acc } from '$lib/dash/store';
	import { site } from '$lib/stores/site';
	import * as m from '$lib/paraglide/messages';
	import { getAccApi } from '$lib/netio';
	import { alerts } from '$lib/stores/alerts';
	import { parseInputTime } from '$lib/dateutil';
	import { fmtAmount } from '$lib/common';
	import { fmtNum, fmtPct } from '$lib/format';
	import {
		MAX_PAIR_FILTER,
		canCheckPair,
		fmtHold,
		fmtWinRate,
		pairFilter,
		perfDurations,
		perfTotals
	} from '$lib/dash/perf';
	import type { OdGroup } from '$lib/order/types';
	import { localizeHref } from '$lib/paraglide/runtime';
	import Icon from '$lib/Icon.svelte';
	import LiveStrategyEquity from '$lib/results/LiveStrategyEquity.svelte';
	import { EmptyState, Kpi, PageHeader, Panel } from '$lib/ui';

	let tabName = $state('day');
	let dataList = $state<OdGroup[]>([]);
	let exitTags = $state<OdGroup[]>([]);
	let enterTags = $state<OdGroup[]>([]);
	let allPairs = $state<string[]>([]);
	let selectedPairs = $state<string[]>([]);

	let durations = $state(perfDurations(null));

	let search = $state({
		startTime: '',
		stopTime: ''
	});

	const tabLabels = [
		{ name: 'day', title: m.by_day() },
		{ name: 'week', title: m.by_week() },
		{ name: 'month', title: m.by_month() },
		{ name: 'symbol', title: m.by_pair() }
	];

	function timeFilters(timezone: string) {
		const start = parseInputTime(search.startTime, timezone);
		const stop = parseInputTime(search.stopTime, timezone);
		if (Number.isNaN(start) || Number.isNaN(stop)) {
			alerts.error(m.invalid_input_time());
			return;
		}
		return { start_ms: start || undefined, end_ms: stop || undefined };
	}

	let performanceRequest = 0;
	// 仅用于呈现：区分首次加载、刷新中与空结果
	let loading = $state(false);
	let loaded = $state(false);
	// the applied time range of the last request, shared with the equity contribution chart
	let appliedRange = $state<{ start?: number; end?: number }>({});

	// 请求范围内全部已平仓订单的合计与胜率，均取自后端
	let totals = $state(perfTotals(null));
	// 柱状图：时间分组按时间先后排列，品种分组沿用接口顺序
	const bars = $derived.by(() => {
		const rows =
			tabName === 'symbol'
				? [...dataList]
				: [...dataList].sort((a, b) => String(a.key).localeCompare(String(b.key)));
		const peak = Math.max(0, ...rows.map((row) => Math.abs(row.profitSum ?? 0)));
		return { rows, peak };
	});

	type SortKey = 'key' | 'closeNum' | 'winRate' | 'profitSum' | 'profitPct';
	let sortKey = $state<SortKey | ''>('');
	let sortDesc = $state(true);
	let pairQuery = $state('');
	const shownPairs = $derived(
		allPairs.filter((pair) => pair.toLowerCase().includes(pairQuery.trim().toLowerCase()))
	);

	function sortValue(row: OdGroup, key: SortKey) {
		if (key === 'key') return String(row.key);
		if (key === 'winRate') return row.closeNum ? Number(row.winRate) || 0 : -1;
		return Number(row[key]) || 0;
	}
	function sorted(rows: OdGroup[], sortable: boolean) {
		if (!sortable || !sortKey) return rows;
		const key = sortKey;
		const dir = sortDesc ? -1 : 1;
		return [...rows].sort((a, b) => {
			const x = sortValue(a, key);
			const y = sortValue(b, key);
			return (typeof x === 'string' ? x.localeCompare(String(y)) : x - (y as number)) * dir;
		});
	}
	function toggleSort(key: SortKey) {
		if (sortKey === key) sortDesc = !sortDesc;
		else {
			sortKey = key;
			sortDesc = key !== 'key';
		}
	}
	function ariaSort(key: SortKey) {
		return sortKey === key ? (sortDesc ? 'descending' : 'ascending') : 'none';
	}

	function dayText(offsetDays: number) {
		const date = new Date(Date.now() - offsetDays * 86400000);
		return new Intl.DateTimeFormat('en-CA', {
			timeZone: $displayTimezone,
			year: 'numeric',
			month: '2-digit',
			day: '2-digit'
		}).format(date);
	}
	function setRange(days: number) {
		search.startTime = days ? dayText(days) : '';
		search.stopTime = '';
		loadData();
	}

	function trend(value: number | undefined) {
		return !value ? '' : value > 0 ? 'up' : 'down';
	}

	function loadData() {
		return loadPerformance($displayTimezone);
	}

	async function loadPerformance(timezone: string) {
		const request = ++performanceRequest;
		const times = timeFilters(timezone);
		if (!times) return;
		const filter = pairFilter(selectedPairs.length, allPairs.length);
		const data = {
			group_by: tabName,
			pairs: filter === 'some' ? selectedPairs : undefined,
			...times,
			timezone
		};

		loading = true;
		appliedRange = { start: times.start_ms, end: times.end_ms };
		// an empty or too long selection shows nothing; sending no pairs would show everything
		const rsp =
			filter === 'none' || filter === 'too_many'
				? { code: 200 }
				: await getAccApi('/performance', data);
		if (request !== performanceRequest) return;
		loading = false;
		loaded = true;
		if (rsp.code !== 200) {
			alerts.error(rsp.msg || m.ui_load_failed());
			return;
		}
		statsShared = !!rsp.history_shared_across_accounts;
		totals = perfTotals(rsp.total);
		dataList.splice(0, dataList.length, ...(rsp.items ?? []));
		exitTags.splice(0, exitTags.length, ...(rsp.exits ?? []));
		durations = perfDurations(rsp.durations);
		enterTags.splice(0, enterTags.length, ...(rsp.enters ?? []));
	}

	let statsShared = $state(false);
	let pairsShared = $state(false);

	async function loadPairs() {
		const times = timeFilters($displayTimezone);
		if (!times) return;
		const rsp = await getAccApi('/task_pairs', times);
		allPairs = rsp.pairs ?? [];
		pairsShared = !!rsp.history_shared_across_accounts;
		if (selectedPairs.length === 0) {
			selectedPairs = [...allPairs];
		}
	}

	function tabKey(event: KeyboardEvent) {
		if (event.key !== 'ArrowRight' && event.key !== 'ArrowLeft') return;
		const index = tabLabels.findIndex((tab) => tab.name === tabName);
		const next =
			(index + (event.key === 'ArrowRight' ? 1 : -1) + tabLabels.length) % tabLabels.length;
		event.preventDefault();
		clickTab(tabLabels[next].name);
		void tick().then(() => document.getElementById(`perf-tab-${tabLabels[next].name}`)?.focus());
	}

	function clickTab(name: string) {
		tabName = name;
		loadData();
	}

	let previousTimezone: string | undefined;
	$effect(() => {
		if (!$site.apiReady || !$acc.account) return;
		const timezone = $displayTimezone;
		if (timezone === previousTimezone) return;
		const firstLoad = previousTimezone === undefined;
		previousTimezone = timezone;
		untrack(() => {
			void loadPerformance(timezone);
			if (firstLoad) void loadPairs();
		});
	});
</script>

{#snippet PerfTable(
	title: string,
	keyLabel: string,
	data: OdGroup[],
	pairLinks: boolean,
	sortable: boolean = false
)}
	<Panel {title} count={data.length || undefined} flush>
		{#if data.length}
			<table class="table table-sm">
				<thead>
					<tr>
						{#snippet sortHead(key: SortKey, label: string, num: boolean, tip?: string)}
							<th
								class={num ? 'num' : ''}
								aria-sort={sortable ? ariaSort(key) : undefined}
								title={tip}
							>
								{#if sortable}
									<button
										type="button"
										class="cursor-pointer hover:text-base-content"
										onclick={() => toggleSort(key)}
									>
										{label}{#if sortKey === key}<Icon
												name={sortDesc ? 'chevron-down' : 'chevron-up'}
												class="ml-0.5 inline size-3"
											/>{/if}
									</button>
								{:else}{label}{/if}
							</th>
						{/snippet}
						{@render sortHead('key', keyLabel, false)}
						{@render sortHead('closeNum', m.win_total_num(), true, m.perf_wins_closed_hint())}
						{@render sortHead('winRate', m.win_rate(), true)}
						{@render sortHead('profitSum', m.total_profit(), true)}
						{@render sortHead('profitPct', m.profit_rate(), true)}
						{#if pairLinks}<th class="w-0"><span class="sr-only">{m.actions()}</span></th>{/if}
					</tr>
				</thead>
				<tbody>
					{#each sorted(data, sortable) as row (row.key)}
						<tr>
							<td class="font-medium wrap-anywhere" title={String(row.key)}>{row.key}</td>
							<td class="num">{row.winNum}/{row.closeNum}</td>
							<td class="num">{fmtWinRate(row)}</td>
							<td class="num {trend(row.profitSum)}" title={fmtAmount(row.profitSum, 4, 2)}
								>{fmtNum(row.profitSum, { digits: 2, minDigits: 2 })}</td
							>
							<td class="num {trend(row.profitPct)}">{fmtPct(row.profitPct, 1)}</td>
							{#if pairLinks}
								<td class="text-right">
									<a
										href={localizeHref('/dash/kline?pair=' + row.key)}
										class="btn btn-ghost btn-xs"
									>
										<Icon name="candles" class="size-3.5" />{m.kline()}
									</a>
								</td>
							{/if}
						</tr>
					{/each}
				</tbody>
			</table>
		{:else if loading && !loaded}
			<div class="flex flex-col gap-2.5 px-4 py-4" role="status" aria-label={m.loading()}>
				<span class="skeleton h-4 w-full"></span><span class="skeleton h-4 w-3/4"></span>
			</div>
		{:else}
			<EmptyState title={m.dashm_perf_empty_title()} description={m.dashm_perf_empty_desc()} />
		{/if}
	</Panel>
{/snippet}

<div class="bb-page" id="perf-panel" role="tabpanel" aria-labelledby="perf-tab-{tabName}">
	<PageHeader title={m.perf()}>
		<div class="tabs tabs-border" role="tablist" tabindex="-1" onkeydown={tabKey}>
			{#each tabLabels as { name, title } (name)}
				<button
					type="button"
					role="tab"
					id="perf-tab-{name}"
					class="tab"
					class:tab-active={tabName === name}
					aria-selected={tabName === name}
					aria-controls="perf-panel"
					tabindex={tabName === name ? 0 : -1}
					onclick={() => clickTab(name)}
				>
					{title}
				</button>
			{/each}
		</div>
	</PageHeader>
	<SharedHistory show={statsShared || pairsShared} />

	<div class="bb-toolbar">
		<label class="input input-sm w-60 max-w-full">
			<span class="bb-subtle whitespace-nowrap">{m.start_time()}</span>
			<input
				type="text"
				class="grow"
				placeholder="YYYYMMDD"
				title={m.perf_range_hint()}
				bind:value={search.startTime}
				onchange={loadData}
			/>
		</label>
		<label class="input input-sm w-60 max-w-full">
			<span class="bb-subtle whitespace-nowrap">{m.end_time()}</span>
			<input
				type="text"
				class="grow"
				placeholder="YYYYMMDD"
				title={m.perf_range_hint()}
				bind:value={search.stopTime}
				onchange={loadData}
			/>
		</label>
		<span class="text-xs bb-subtle">{$displayTimezone}</span>
		<div class="join">
			{#each [[7, m.perf_range_7d()], [30, m.perf_range_30d()], [90, m.perf_range_90d()], [0, m.perf_range_all()]] as [days, label] (days)}
				<button type="button" class="btn btn-sm join-item" onclick={() => setRange(Number(days))}
					>{label}</button
				>
			{/each}
		</div>
		{#if tabName !== 'symbol' && allPairs.length > 0}
			<details class="dropdown">
				<summary class="btn btn-sm">
					<Icon name="filter" class="size-4" />{m.dashm_perf_pairs({
						num: selectedPairs.length,
						total: allPairs.length
					})}
					<Icon name="chevron-down" class="size-3.5" />
				</summary>
				<div class="dropdown-content z-30 mt-1 w-64 max-w-[90vw] rounded-md bg-base-100 p-2">
					<div class="mb-1 flex gap-1 border-b border-base-300 pb-1">
						<button
							type="button"
							class="btn btn-ghost btn-xs"
							onclick={() => {
								selectedPairs = [...allPairs];
								loadData();
							}}>{m.dashm_select_all()}</button
						>
						<button
							type="button"
							class="btn btn-ghost btn-xs"
							onclick={() => {
								selectedPairs = [];
								loadData();
							}}>{m.dashm_select_none()}</button
						>
					</div>
					<input
						type="search"
						class="input input-xs mb-1 w-full"
						placeholder={m.perf_pairs_search()}
						aria-label={m.perf_pairs_search()}
						bind:value={pairQuery}
					/>
					<p class="bb-subtle mb-1 text-xs">{m.perf_pairs_limit({ num: MAX_PAIR_FILTER })}</p>
					<div class="flex max-h-72 flex-col overflow-y-auto">
						{#each shownPairs as pair (pair)}
							<label class="bb-check">
								<input
									type="checkbox"
									class="checkbox checkbox-primary checkbox-xs"
									bind:group={selectedPairs}
									value={pair}
									disabled={!selectedPairs.includes(pair) &&
										!canCheckPair(selectedPairs.length, allPairs.length)}
									onchange={() => tick().then(loadData)}
								/>
								<span class="wrap-anywhere">{pair}</span>
							</label>
						{/each}
					</div>
				</div>
			</details>
		{/if}
		<button
			type="button"
			class="btn btn-ghost btn-sm ml-auto"
			disabled={loading}
			onclick={loadData}
		>
			{#if loading}
				<span class="loading loading-spinner loading-xs" aria-hidden="true"></span>
			{:else}
				<Icon name="refresh" class="size-4" />
			{/if}
			{m.refresh()}
		</button>
	</div>

	{#if pairFilter(selectedPairs.length, allPairs.length) === 'too_many'}
		<div class="alert alert-warning alert-soft text-sm" role="alert">
			{m.perf_pairs_too_many({ num: MAX_PAIR_FILTER, selected: selectedPairs.length })}
		</div>
	{/if}

	<div class="bb-kpis">
		<Kpi
			label={m.total_profit()}
			value={fmtAmount(totals.profitSum, 2, 2)}
			trend={totals.profitSum}
			sub={m.dashm_perf_groups({ num: dataList.length })}
		/>
		<Kpi
			label={m.win_total_num()}
			value={`${totals.winNum}/${totals.closeNum}`}
			sub={totals.closeNum ? `${m.win_rate()} ${fmtWinRate(totals, 1)}` : undefined}
		/>
		<Kpi
			compact
			label={m.win_duration()}
			value={fmtHold(durations.wins)}
			hint={m.perf_avg_hold()}
		/>
		<Kpi
			compact
			label={m.draw_duration()}
			value={fmtHold(durations.draws)}
			hint={m.perf_avg_hold()}
		/>
		<Kpi
			compact
			label={m.loss_duration()}
			value={fmtHold(durations.losses)}
			hint={m.perf_avg_hold()}
		/>
	</div>

	{#if bars.rows.length > 1 && bars.peak > 0}
		<Panel title={m.dashm_perf_chart()}>
			{#snippet actions()}
				<span class="num text-xs bb-subtle">±{fmtAmount(bars.peak, 2, 2)}</span>
			{/snippet}
			<div class="bb-bars-wrap">
				<div class="bb-bars-axis num text-xs bb-subtle" aria-hidden="true">
					<span>+{fmtAmount(bars.peak, 2, 2)}</span><span>0</span><span
						>-{fmtAmount(bars.peak, 2, 2)}</span
					>
				</div>
				<div class="bb-bars" role="list" aria-label={m.dashm_perf_chart()}>
					{#each bars.rows as row (row.key)}
						{@const size = Math.max(2, (Math.abs(row.profitSum) / bars.peak) * 100)}
						<div
							class="bb-bar"
							role="listitem"
							tabindex="0"
							title={`${row.key}: ${fmtAmount(row.profitSum, 4, 2)}`}
							aria-label={`${row.key}: ${fmtAmount(row.profitSum, 4, 2)}`}
						>
							<div class="bb-bar-half is-up">
								{#if row.profitSum > 0}<span style="height: {size}%"></span>{/if}
							</div>
							<div class="bb-bar-half is-down">
								{#if row.profitSum < 0}<span style="height: {size}%"></span>{/if}
							</div>
						</div>
					{/each}
				</div>
			</div>
			<div class="mt-1.5 flex justify-between gap-4 text-xs bb-subtle">
				<span class="truncate">{bars.rows[0].key}</span>
				<span class="truncate">{bars.rows[bars.rows.length - 1].key}</span>
			</div>
		</Panel>
	{/if}

	<Panel title={m.se_title()}>
		<LiveStrategyEquity startMS={appliedRange.start} endMS={appliedRange.end} />
	</Panel>

	{@render PerfTable(
		tabName === 'symbol'
			? m.by_pair()
			: (tabLabels.find((tab) => tab.name === tabName)?.title ?? m.date()),
		tabName === 'symbol' ? m.pair() : m.date(),
		dataList,

		tabName === 'symbol',
		true
	)}

	<div class="grid gap-4 lg:grid-cols-2">
		{@render PerfTable(m.enter_reason(), m.perf_reason_col(), enterTags, false)}
		{@render PerfTable(m.exit_reason(), m.perf_reason_col(), exitTags, false)}
	</div>
</div>

<style>
	.bb-check {
		display: flex;
		align-items: center;
		gap: 0.5rem;
		padding: 0.3125rem 0.375rem;
		border-radius: var(--radius-field);
		font-size: 0.8125rem;
		cursor: pointer;
	}
	.bb-check:hover {
		background: var(--bb-hover);
	}

	.bb-bars {
		display: flex;
		align-items: stretch;
		gap: 2px;
		height: 12rem;
		flex: 1 1 auto;
		min-width: 0;
	}
	.bb-bar {
		display: flex;
		flex: 1 1 0;
		flex-direction: column;
		min-width: 2px;
		max-width: 5rem;
	}
	.bb-bars-wrap {
		display: flex;
		gap: 0.5rem;
	}
	.bb-bars-axis {
		display: flex;
		flex-direction: column;
		justify-content: space-between;
		text-align: right;
		flex: 0 0 auto;
	}
	.bb-bar:hover,
	.bb-bar:focus-visible {
		background: var(--bb-hover);
	}
	.bb-bar-half {
		display: flex;
		flex: 1 1 0;
		min-height: 0;
	}
	.bb-bar-half.is-up {
		align-items: flex-end;
		border-bottom: 1px solid var(--color-base-300);
	}
	.bb-bar-half.is-down {
		align-items: flex-start;
	}
	.bb-bar-half > span {
		display: block;
		width: 100%;
	}
	.bb-bar-half.is-up > span {
		background: var(--bb-up);
		border-radius: 2px 2px 0 0;
	}
	.bb-bar-half.is-down > span {
		background: var(--bb-down);
		border-radius: 0 0 2px 2px;
	}
</style>
