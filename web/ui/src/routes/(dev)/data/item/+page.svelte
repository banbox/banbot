<script lang="ts">
	import { tabKeys } from '$lib/ui/a11y';
	import { offsetCursor } from '$lib/cursor';
	import { displayTimezone } from '$lib/stores/timezone';
	import { page } from '$app/state';
	import { getContext, onMount } from 'svelte';
	import { agentContext, type SetAgentContext } from '$lib/agent/api';
	import { pageSelection } from '$lib/agent/context';
	import { getApi, postApi } from '$lib/netio';
	import type { SymbolView } from '$lib/dev/common';
	import * as m from '$lib/paraglide/messages.js';
	import { alerts } from '$lib/stores/alerts';
	import { fmtNum } from '$lib/format';
	import { fmtDateStr, TFToSecs, parseInputTime } from '$lib/dateutil';
	import { fmtSpan } from '$lib/duration';
	import { makePeriod } from '$lib/kline/coms';
	import Icon from '$lib/Icon.svelte';
	import { PageHeader, Panel, EmptyState, Kpi, Notice } from '$lib/ui';
	import DrawerDataTools from '$lib/dev/DrawerDataTools.svelte';
	import { pagination } from '$lib/Snippets.svelte';
	import { localizeHref } from '$lib/paraglide/runtime';
	import { modals } from '$lib/stores/modals';
	import { dataSearch, dataSelection, type DataSelection } from '$lib/backtest/research';

	let symbol = $state<SymbolView | null>(null);
	let symbolLoading = $state(true);
	// The assistant sees which symbol is open.
	const setAgentContext = getContext<SetAgentContext | undefined>(agentContext);
	$effect(() => {
		setAgentContext?.({ selection: symbol ? pageSelection('symbol', symbol.symbol) : undefined });
		return () => setAgentContext?.({});
	});
	let symbolError = $state('');
	let listLoading = $state(false);
	// eslint-disable-next-line @typescript-eslint/no-explicit-any -- untyped JSON / server payload boundary
	let sranges = $state<any[]>([]);
	// eslint-disable-next-line @typescript-eslint/no-explicit-any -- untyped JSON / server payload boundary
	let adjFactors = $state<any[]>([]);
	let activeTab = $state('sranges');
	let id = $state('');

	// 过滤条件
	let timeframe = $state('1d');
	let startDate = $state('');
	let endDate = $state('');
	let currentPage = $state(1);
	let pageSize = $state(20);

	let isDrawerOpen = $state(false);
	let downloadRange = $state<DataSelection | null>(null);
	let downloading = $state(false);
	let maintenanceTaskID = $state<number>();

	// 数据列表
	// eslint-disable-next-line @typescript-eslint/no-explicit-any -- untyped JSON / server payload boundary
	let dataList = $state<any[]>([]);
	let total = $state(0);

	onMount(() => {
		id = page.url.searchParams.get('id') || '';
		if (page.url.searchParams.has('download')) downloadRange = dataSelection(page.url.searchParams);
		loadSymbolInfo();
	});

	const tfKpiText = $derived.by(() => {
		const tfs = getTimeframes();
		if (!tfs.length) return '-';
		return tfs.length > 5 ? `${tfs.slice(0, 5).join(' ')} +${tfs.length - 5}` : tfs.join(' ');
	});

	async function loadSymbolInfo() {
		symbolLoading = true;
		symbolError = '';
		const rsp = await getApi('/dev/symbol_info', { id });
		symbolLoading = false;
		if (rsp.code != 200) {
			symbolError = rsp.msg || m.dr_load_symbol_failed();
			alerts.error(rsp.msg || m.dr_load_symbol_failed());
			return;
		}
		symbol = rsp.symbol;
		sranges = rsp.sranges || [];
		adjFactors = rsp.adjFactors;
	}

	function backtestHref(tf: string, start: number, end: number) {
		if (
			!symbol ||
			!tf ||
			!Number.isFinite(start) ||
			!Number.isFinite(end) ||
			start <= 0 ||
			end <= start
		)
			return undefined;
		return localizeHref(
			`/backtest/new?${dataSearch({
				sid: symbol.sid,
				timeframe: tf,
				start_ms: start,
				end_ms: end
			})}`
		);
	}
	const customRangeHref = $derived(
		backtestHref(
			timeframe,
			parseInputTime(startDate, $displayTimezone),
			parseInputTime(endDate, $displayTimezone)
		)
	);

	async function downloadGap() {
		if (!symbol || !downloadRange || downloadRange.sid !== symbol.sid || downloading) return;
		const range = downloadRange;
		downloading = true;
		try {
			const args = {
				action: 'download',
				market: symbol.market,
				pairs: [symbol.symbol],
				periods: [range.timeframe],
				startMs: range.start_ms,
				endMs: range.end_ms
			};
			let response = await postApi('/dev/data_tools', args);
			if (response.code === 409) {
				if (
					!(await modals.confirm(m.confirm_run() + (response.msg || '').replaceAll('\n', '<br>')))
				)
					return;
				response = await postApi('/dev/data_tools', { ...args, force: true });
			}
			if (response.code === 200) {
				alerts.success(m.research_download_queued());
				if (typeof response.task_id === 'number') maintenanceTaskID = response.task_id;
				downloadRange = null;
			} else alerts.error(response.msg || m.bt_request_failed());
		} finally {
			downloading = false;
		}
	}

	async function loadGaps() {
		if (!timeframe) {
			alerts.error(m.dr_timeframe_required());
			return;
		}
		const start = parseInputTime(startDate, $displayTimezone);
		const end = parseInputTime(endDate, $displayTimezone);
		if (Number.isNaN(start) || Number.isNaN(end)) {
			alerts.error(m.invalid_input_time());
			return;
		}
		listLoading = true;
		const rsp = await getApi('/dev/symbol_gaps', {
			id,
			tf: timeframe,
			start,
			end,
			cursor: offsetCursor((currentPage - 1) * pageSize),
			limit: pageSize
		});
		listLoading = false;
		if (rsp.code != 200) {
			alerts.error(rsp.msg || m.dr_load_gaps_failed());
			return;
		}
		dataList = rsp.items;
		total = rsp.total;
	}

	async function loadData(start: number = 0, end: number = 0) {
		if (!timeframe) {
			alerts.error(m.dr_timeframe_required());
			return;
		}
		// paging backwards passes only `end`: filling the start date there would return the first page again
		const floor = !start && end && startDate ? parseInputTime(startDate, $displayTimezone) : 0;
		if (!start && !end && startDate) {
			start = parseInputTime(startDate, $displayTimezone);
		}
		if (!end && endDate) {
			end = parseInputTime(endDate, $displayTimezone);
		}
		if (Number.isNaN(start) || Number.isNaN(end)) {
			alerts.error(m.invalid_input_time());
			return;
		}
		listLoading = true;
		const rsp = await getApi('/dev/symbol_data', {
			id,
			tf: timeframe,
			start,
			end,
			limit: pageSize
		});
		listLoading = false;
		if (rsp.code != 200) {
			alerts.error(rsp.msg || m.dr_load_data_failed());
			return;
		}
		dataList = floor ? rsp.data.filter((row: number[]) => row[0] >= floor) : rsp.data;
	}

	$effect(() => {
		if (activeTab === 'gaps') {
			setTimeout(loadGaps, 0);
		} else if (activeTab === 'data') {
			setTimeout(loadData, 0);
		}
	});

	function handlePageChange(newPage: number) {
		const chg = newPage - currentPage;
		currentPage = newPage;
		if (activeTab === 'gaps') {
			loadGaps();
		} else if (activeTab === 'data') {
			let start = 0;
			let end = 0;
			if (dataList.length > 0) {
				if (chg > 0) {
					start = dataList[dataList.length - 1][0] + TFToSecs(timeframe) * 1000;
				} else if (chg < 0) {
					end = dataList[0][0];
				}
			}
			loadData(start, end);
		}
	}

	function handlePageSizeChange(newSize: number) {
		pageSize = newSize;
		currentPage = 1;
		if (activeTab === 'gaps') {
			loadGaps();
		} else if (activeTab === 'data') {
			loadData();
		}
	}

	function setMenuItem(item: string) {
		if ((item === 'data' || item === 'gaps') && !timeframe) {
			timeframe = getTimeframes()[0] || '1d';
		}
		currentPage = 1;
		total = 0;
		dataList = [];
		activeTab = item;
	}

	// 筛选即时生效：周期或日期变化后回到第一页重新加载
	function reload() {
		currentPage = 1;
		if (activeTab === 'gaps') loadGaps();
		else if (activeTab === 'data') loadData();
	}

	// 覆盖概览：全部来自 symbol_info 返回的 sranges
	const covered = $derived(sranges.filter((r) => r?.has_data));
	const firstMS = $derived(covered.length ? Math.min(...covered.map((r) => r.start_ms)) : 0);
	const lastMS = $derived(covered.length ? Math.max(...covered.map((r) => r.stop_ms)) : 0);
	const holeCount = $derived(sranges.filter((r) => r && !r.has_data).length);
	const spanStart = $derived(sranges.length ? Math.min(...sranges.map((r) => r.start_ms)) : 0);
	const spanEnd = $derived(sranges.length ? Math.max(...sranges.map((r) => r.stop_ms)) : 0);
	const timeline = $derived.by(() => {
		// eslint-disable-next-line svelte/prefer-svelte-reactivity, @typescript-eslint/no-explicit-any -- local scratch map in a pure computation; range items are untyped server payloads
		const lanes = new Map<string, { timeframe: string; table: string; items: any[] }>();
		for (const range of sranges) {
			if (!range?.timeframe) continue;
			const key = `${range.timeframe}\n${range.table}`;
			if (!lanes.has(key))
				lanes.set(key, { timeframe: range.timeframe, table: range.table, items: [] });
			lanes.get(key)!.items.push(range);
		}
		return [...lanes.values()].sort(
			(a, b) => makePeriod(a.timeframe).secs - makePeriod(b.timeframe).secs
		);
	});
	// eslint-disable-next-line @typescript-eslint/no-explicit-any -- untyped JSON / server payload boundary
	function segmentStyle(range: any) {
		const span = spanEnd - spanStart;
		if (span <= 0) return 'left: 0; width: 100%';
		const left = ((range.start_ms - spanStart) / span) * 100;
		const width = ((range.stop_ms - range.start_ms) / span) * 100;
		return `left: ${left.toFixed(3)}%; width: max(2px, ${width.toFixed(3)}%)`;
	}
	// eslint-disable-next-line @typescript-eslint/no-explicit-any -- untyped JSON / server payload boundary
	function estimatedRows(range: any) {
		const secs = TFToSecs(range.timeframe);
		return secs ? Math.round((range.stop_ms - range.start_ms) / 1000 / secs).toLocaleString() : '-';
	}

	// 获取所有可用的时间周期
	function getTimeframes() {
		// eslint-disable-next-line svelte/prefer-svelte-reactivity -- local scratch value inside a pure computation, not reactive state
		const tfs = new Set<string>();
		sranges.filter((r) => r?.timeframe).forEach((r) => tfs.add(r.timeframe));
		return Array.from(tfs).sort((a, b) => {
			return makePeriod(a).secs - makePeriod(b).secs;
		});
	}

	// 过滤复权因子
	function filterAdjFactors() {
		let filtered = [...adjFactors];
		if (startDate) {
			const start = parseInputTime(startDate, $displayTimezone);
			filtered = filtered.filter((f) => f.time >= start);
		}
		if (endDate) {
			const end = parseInputTime(endDate, $displayTimezone);
			filtered = filtered.filter((f) => f.time <= end);
		}
		return filtered;
	}

	const span = (seconds: number) =>
		fmtSpan(seconds, { days: m.days(), hours: m.hours(), mins: m.mins() });
</script>

<svelte:head><title>{symbol?.symbol ?? m.details()} · Banbot</title></svelte:head>

<div class="bb-page">
	<PageHeader
		title={symbol?.symbol ?? (id ? `#${id}` : m.details())}
		backHref={localizeHref('/data')}
		backLabel={m.nav_market_data()}
	>
		{#snippet meta()}
			{#if symbol}
				<span class="badge badge-sm badge-soft">{symbol.venue}</span>
				{#if symbol.market}<span class="badge badge-sm badge-soft">{symbol.market}</span>{/if}
				<span class="bb-subtle text-xs tabular-nums">ID {id}</span>
			{/if}
		{/snippet}
		{#snippet actions()}
			{#if maintenanceTaskID}
				<a class="link link-primary text-sm" href={localizeHref(`/tasks?id=${maintenanceTaskID}`)}
					>{m.agent_task_ref({ id: maintenanceTaskID })}</a
				>
			{/if}
			<a class="btn btn-sm btn-ghost" href={localizeHref('/tasks')}>{m.task_center()}</a>
			<button class="btn btn-sm" onclick={() => (isDrawerOpen = true)}>
				<Icon name="tool" class="size-4" />{m.data_tools()}
			</button>
		{/snippet}
		{#if symbol}
			<div role="tablist" use:tabKeys class="tabs tabs-border">
				<button
					role="tab"
					class="tab"
					class:tab-active={activeTab === 'sranges'}
					aria-selected={activeTab === 'sranges'}
					onclick={() => setMenuItem('sranges')}>{m.kline_range()}</button
				>
				{#if symbol?.combined}
					<button
						role="tab"
						class="tab"
						class:tab-active={activeTab === 'adjs'}
						aria-selected={activeTab === 'adjs'}
						onclick={() => setMenuItem('adjs')}>{m.adj_factor()}</button
					>
				{/if}
				<button
					role="tab"
					class="tab"
					class:tab-active={activeTab === 'gaps'}
					aria-selected={activeTab === 'gaps'}
					onclick={() => setMenuItem('gaps')}>{m.gaps()}</button
				>
				<button
					role="tab"
					class="tab"
					class:tab-active={activeTab === 'data'}
					aria-selected={activeTab === 'data'}
					onclick={() => setMenuItem('data')}>{m.data()}</button
				>
			</div>
		{/if}
	</PageHeader>

	{#if symbolLoading}
		<div class="bb-kpis" role="status" aria-label={m.loading()}>
			{#each [...Array(4).keys()] as i (i)}
				<div class="bb-kpi">
					<div class="skeleton h-3 w-16"></div>
					<div class="skeleton mt-1 h-6 w-32"></div>
				</div>
			{/each}
		</div>
	{:else if !symbol}
		<Panel>
			<EmptyState
				tone="error"
				title={m.dr_symbol_failed()}
				description={symbolError || m.dr_symbol_failed_desc()}
			>
				<button class="btn btn-sm" onclick={loadSymbolInfo}>{m.refresh()}</button>
				<a class="btn btn-sm" href={localizeHref('/data')}>{m.nav_market_data()}</a>
			</EmptyState>
		</Panel>
	{:else}
		{#if downloadRange?.sid === symbol.sid}
			<Notice tone="warn" compact>
				<span class="font-medium">{m.dr_gap_pending()}</span>
				<span class="tabular-nums"
					>{downloadRange.timeframe} · {fmtDateStr(
						downloadRange.start_ms,
						undefined,
						$displayTimezone
					)} –
					{fmtDateStr(downloadRange.end_ms, undefined, $displayTimezone)}</span
				>
				{#snippet actions()}
					<button class="btn btn-sm btn-primary" disabled={downloading} onclick={downloadGap}>
						{#if downloading}<span class="loading loading-spinner loading-xs"
							></span>{/if}{m.research_gap()}
					</button>
				{/snippet}
			</Notice>
		{/if}

		<div class="bb-kpis">
			<Kpi
				compact
				label={m.dr_gap_segments()}
				value={fmtNum(holeCount, { digits: 0 })}
				tone={holeCount > 0 ? 'warn' : 'neutral'}
			/>
			<Kpi compact label={m.timeframe()} value={tfKpiText} hint={getTimeframes().join(' ')} />
			<Kpi
				compact
				label="{m.dr_range_start()} ({$displayTimezone})"
				value={firstMS ? fmtDateStr(firstMS, 'YYYY-MM-DD HH:mm', $displayTimezone) : '-'}
			/>
			<Kpi
				compact
				label="{m.dr_range_end()} ({$displayTimezone})"
				value={lastMS ? fmtDateStr(lastMS, 'YYYY-MM-DD HH:mm', $displayTimezone) : '-'}
			/>
			<Kpi
				compact
				label={m.duration()}
				value={firstMS && lastMS ? span((lastMS - firstMS) / 1000) : '-'}
			/>
		</div>

		{#if activeTab === 'sranges'}
			{#if sranges.length === 0}
				<Panel>
					<EmptyState
						icon="candles"
						title={m.dr_ranges_none()}
						description={m.dr_ranges_none_desc()}
					>
						<button class="btn btn-sm" onclick={() => (isDrawerOpen = true)}
							>{m.data_tools()}</button
						>
					</EmptyState>
				</Panel>
			{:else}
				<Panel title={m.dr_timeline()}>
					{#snippet actions()}
						<span class="flex items-center gap-1.5 text-xs bb-muted"
							><span class="lane-key is-data"></span>{m.advanced_data_covered()}</span
						>
						<span class="flex items-center gap-1.5 text-xs bb-muted"
							><span class="lane-key is-hole"></span>{m.advanced_data_known_empty()}</span
						>
					{/snippet}
					<div
						class="grid grid-cols-[max-content_minmax(0,1fr)] items-center gap-x-3 gap-y-2 text-[0.8125rem]"
					>
						{#each timeline as lane (lane.timeframe + lane.table)}
							<div class="min-w-0">
								<span class="font-medium">{lane.timeframe}</span>
								{#if lane.table !== `kline_${lane.timeframe}`}<span class="bb-subtle ml-1 text-xs"
										>{lane.table}</span
									>{/if}
							</div>
							<div class="lane">
								{#each lane.items as range, _i (_i)}
									<span
										class="lane-seg"
										class:is-data={range.has_data}
										class:is-hole={!range.has_data}
										style={segmentStyle(range)}
										title="{fmtDateStr(range.start_ms, undefined, $displayTimezone)} – {fmtDateStr(
											range.stop_ms,
											undefined,
											$displayTimezone
										)}"
									></span>
								{/each}
							</div>
						{/each}
						<div></div>
						<div class="bb-subtle flex justify-between text-xs tabular-nums">
							<span>{fmtDateStr(spanStart, 'YYYY-MM-DD', $displayTimezone)}</span>
							<span>{fmtDateStr(spanEnd, 'YYYY-MM-DD', $displayTimezone)}</span>
						</div>
					</div>
				</Panel>

				<Panel title={m.kline_range()} count={sranges.length} flush>
					<table class="table table-sm">
						<thead>
							<tr>
								<th>{m.timeframe()}</th>
								<th>{m.advanced_data_table()}</th>
								<th>{m.start_time()} ({$displayTimezone})</th>
								<th>{m.end_time()} ({$displayTimezone})</th>
								<th class="num">{m.duration()}</th>
								<th class="num">{m.advanced_data_estimated_rows()}</th>
								<th>{m.status()}</th>
								<th></th>
							</tr>
						</thead>
						<tbody>
							{#each sranges as info (`${info.timeframe}:${info.table}:${info.start_ms}:${info.stop_ms}`)}
								<tr>
									<td class="font-medium">{info.timeframe}</td>
									<td>{info.table}</td>
									<td class="whitespace-nowrap"
										>{fmtDateStr(info.start_ms, undefined, $displayTimezone)}</td
									>
									<td class="whitespace-nowrap"
										>{fmtDateStr(info.stop_ms, undefined, $displayTimezone)}</td
									>
									<td class="num">{span((info.stop_ms - info.start_ms) / 1000)}</td>
									<td class="num">{estimatedRows(info)}</td>
									<td
										><span
											class="badge badge-sm badge-soft whitespace-nowrap {info.has_data
												? 'badge-success'
												: 'badge-warning'}"
											>{info.has_data
												? m.advanced_data_covered()
												: m.advanced_data_known_empty()}</span
										></td
									>
									<td class="whitespace-nowrap text-right">
										{#if info.has_data && info.table === `kline_${info.timeframe}`}
											<a
												class="btn btn-xs btn-ghost"
												href={backtestHref(info.timeframe, info.start_ms, info.stop_ms)}
												>{m.research_new_from_range()}</a
											>
										{/if}
									</td>
								</tr>
							{/each}
						</tbody>
					</table>
				</Panel>
			{/if}
		{:else if activeTab === 'adjs'}
			{@const factors = filterAdjFactors()}
			<Panel title={m.adj_factor()} count={factors.length} flush>
				{#snippet actions()}
					<input
						type="date"
						class="input input-sm w-36"
						aria-label={m.start_time()}
						bind:value={startDate}
					/>
					<input
						type="date"
						class="input input-sm w-36"
						aria-label={m.end_time()}
						bind:value={endDate}
					/>
				{/snippet}
				{#if factors.length === 0}
					<EmptyState title={m.dr_adj_empty()} />
				{:else}
					<table class="table table-sm">
						<thead>
							<tr>
								<th>{m.time()} ({$displayTimezone})</th>
								<th class="num">{m.adj_factor()}</th>
							</tr>
						</thead>
						<tbody>
							{#each factors as adj (adj.time)}
								<tr>
									<td class="whitespace-nowrap"
										>{fmtDateStr(adj.time, undefined, $displayTimezone)}</td
									>
									<td class="num">{adj.factor}</td>
								</tr>
							{/each}
						</tbody>
					</table>
				{/if}
			</Panel>
		{:else if activeTab === 'gaps' || activeTab === 'data'}
			<Panel
				title={activeTab === 'gaps' ? m.gaps() : m.data()}
				count={activeTab === 'gaps' && total ? total : undefined}
				flush
			>
				{#snippet actions()}
					<select
						class="select select-sm w-24"
						aria-label={m.timeframe()}
						bind:value={timeframe}
						onchange={reload}
					>
						<option value="">{m.timeframe()}</option>
						{#each getTimeframes() as tf (tf)}
							<option value={tf}>{tf}</option>
						{/each}
					</select>
					<input
						type="date"
						class="input input-sm w-36"
						aria-label={m.start_time()}
						bind:value={startDate}
						onchange={reload}
					/>
					<input
						type="date"
						class="input input-sm w-36"
						aria-label={m.end_time()}
						bind:value={endDate}
						onchange={reload}
					/>
					<button
						class="btn btn-ghost btn-sm btn-square"
						aria-label={m.refresh()}
						title={m.refresh()}
						disabled={listLoading}
						onclick={() => {
							if (activeTab === 'gaps') loadGaps();
							else loadData();
						}}
					>
						<Icon name="refresh" class="size-4" />
					</button>
					{#if customRangeHref}<a class="btn btn-sm" href={customRangeHref}
							>{m.research_new_from_range()}</a
						>{/if}
				{/snippet}
				{#if !dataList?.length}
					{#if listLoading}
						<p class="flex items-center gap-2 p-4 text-sm bb-muted" role="status">
							<span class="loading loading-spinner loading-xs"></span>{m.loading()}
						</p>
					{:else if activeTab === 'gaps'}
						<EmptyState
							icon="check-circle"
							title={m.dr_gaps_empty()}
							description={m.dr_gaps_empty_desc()}
						/>
					{:else}
						<EmptyState
							icon="candles"
							title={m.advanced_data_no_rows()}
							description={m.dr_data_empty_desc()}
						/>
					{/if}
				{:else}
					<table class="table table-sm">
						<thead>
							<tr>
								{#if activeTab === 'gaps'}
									<th>{m.timeframe()}</th>
									<th>{m.start_time()} ({$displayTimezone})</th>
									<th>{m.end_time()} ({$displayTimezone})</th>
									<th class="num">{m.dr_gap_bars()}</th>
									<th>{m.indeed_empty()}</th>
								{:else}
									<th>{m.time()} ({$displayTimezone})</th>
									<th class="num">{m.kopen()}</th>
									<th class="num">{m.khigh()}</th>
									<th class="num">{m.klow()}</th>
									<th class="num">{m.kclose()}</th>
									<th class="num">{m.kvolume()}</th>
								{/if}
							</tr>
						</thead>
						<tbody>
							{#each dataList as item (activeTab === 'gaps' ? `${item.timeframe}:${item.start_ms}:${item.stop_ms}` : item[0])}
								<tr>
									{#if activeTab === 'gaps'}
										<td class="font-medium">{item.timeframe}</td>
										<td class="whitespace-nowrap"
											>{fmtDateStr(item.start_ms, undefined, $displayTimezone)}</td
										>
										<td class="whitespace-nowrap"
											>{fmtDateStr(item.stop_ms, undefined, $displayTimezone)}</td
										>
										<td class="num"
											>{Math.round(
												(item.stop_ms - item.start_ms) / 1000 / TFToSecs(item.timeframe)
											)}</td
										>
										<td>{!item.has_data ? m.yes() : m.no()}</td>
									{:else}
										<td class="whitespace-nowrap"
											>{fmtDateStr(item[0], undefined, $displayTimezone)}</td
										>
										<td class="num">{item[1]}</td>
										<td class="num">{item[2]}</td>
										<td class="num">{item[3]}</td>
										<td class="num">{item[4]}</td>
										<td class="num">{fmtNum(item[5], { digits: 8 })}</td>
									{/if}
								</tr>
							{/each}
						</tbody>
					</table>
				{/if}
				<div class="border-t border-base-300 px-3 py-2 text-[0.8125rem]">
					{@render pagination(total, pageSize, currentPage, handlePageChange, handlePageSizeChange)}
				</div>
			</Panel>
		{/if}
	{/if}
</div>

<DrawerDataTools bind:show={isDrawerOpen} onTask={(id) => (maintenanceTaskID = id)} />

<style>
	.lane {
		position: relative;
		height: 0.875rem;
		border-radius: 2px;
		background: var(--color-base-200);
		overflow: hidden;
	}
	.lane-seg {
		position: absolute;
		top: 0;
		bottom: 0;
	}
	.lane-seg.is-data,
	.lane-key.is-data {
		background: color-mix(in oklab, var(--color-primary) 70%, var(--color-base-100));
	}
	.lane-seg.is-hole,
	.lane-key.is-hole {
		background: var(--color-warning);
	}
	.lane-key {
		display: inline-block;
		width: 0.75rem;
		height: 0.5rem;
		border-radius: 1px;
	}
</style>
