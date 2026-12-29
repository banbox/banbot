<script lang="ts">
	import { offsetCursor } from '$lib/cursor';
	import { latestOnly } from '$lib/latest';
	import { displayTimezone } from '$lib/stores/timezone';
	import { getContext, onMount, untrack } from 'svelte';
	import { agentContext, type SetAgentContext } from '$lib/agent/api';
	import { pageSelection } from '$lib/agent/context';
	import { browser } from '$app/env';
	import { goto } from '$app/navigation';
	import { page } from '$app/state';
	import Icon from '$lib/Icon.svelte';
	import { PageHeader, Panel, EmptyState } from '$lib/ui';
	import { getApi } from '$lib/netio';
	import type { SymbolView, MarketRef } from '$lib/dev/common';
	import * as m from '../../../lib/paraglide/messages.js';
	import DrawerDataTools from '$lib/dev/DrawerDataTools.svelte';
	import { fmtDateStr, TFToSecs } from '$lib/dateutil';
	import { pagination } from '$lib/Snippets.svelte';
	import Pagination from '$lib/ui/Pagination.svelte';
	import { localizeHref } from '$lib/paraglide/runtime';
	import { dataSearch } from '$lib/backtest/research';
	import { rangeKey } from '$lib/dev/coverage';

	// 状态变量
	let symbols: SymbolView[] = $state([]);
	let dataSources: DataSourceStatus[] = $state([]);
	let capabilities = $state<SourceCapability[]>([]);
	let sourcesLoading = $state(true);
	let sourcesError = $state(false);
	let seriesRanges: SeriesRangeSummary[] = $state([]);
	let rangesLoading = $state(true);
	let rangesError = $state(false);
	let seriesTotal = $state(0);
	let seriesPage = $state(1);
	let seriesPageSize = $state(20);
	let symbolsLoading = $state(true);
	let symbolsError = $state(false);
	let totalCount = $state(0);
	let currentPage = $state(1);
	let pageSize = $state(20);

	// Markets of the runtime, reported with the symbol list.
	let marketOptions = $state<MarketRef[]>([]);

	// 工具抽屉状态
	let isDrawerOpen = $state(false);
	let toolsTab = $state<'download' | undefined>();
	let maintenanceTaskID = $state<number>();

	// Follow the task started from the drawer and re-read the listings once it ends (pending 1, running 2).
	$effect(() => {
		const id = maintenanceTaskID;
		if (!id) return;
		let active = true;
		let timer: ReturnType<typeof setTimeout>;
		async function follow() {
			// the center endpoint covers imports as well as downloads
			const task = await getApi('/dev/task', { id });
			if (!active) return;
			if (task.code === 200 && (task.status === 1 || task.status === 2)) {
				timer = setTimeout(follow, 2000);
				return;
			}
			untrack(() => {
				void fetchSeriesRanges();
				void fetchSymbols();
			});
		}
		void follow();
		return () => {
			active = false;
			clearTimeout(timer);
		};
	});

	// 筛选条件
	let selectedMarket = $state('');
	let symbolFilter = $state('');
	// The symbol list is keyset-paged: pageCursors[n-1] is the cursor that opens page n.
	let pageCursors = [''];
	let symbolsSeq = 0;
	let seriesSource = $state('');
	let seriesTable = $state('');
	let seriesTimeframe = $state('');
	let seriesSid = $state('');
	let seriesHasData = $state('all');

	type OpStatus = {
		state: string;
		error?: string;
		at_ms?: number;
		sid?: number;
		timeframe?: string;
		start_ms?: number;
		end_ms?: number;
		rows?: number;
		subs?: number;
	};

	type DataSourceStatus = {
		name: string;
		health: string;
		registered_at_ms: number;
		register_source: string;
		version?: string;
		type: string;
		timeframe: string;
		table: string;
		duplicate_registrations?: number;
		last_error?: string;
		last_backfill: OpStatus;
		subscription: OpStatus;
	};

	type SourceCapability = {
		name: string;
		timeframe: string;
		timeframes: string[];
		tables?: Record<string, string>;
		visibility: string;
		download: boolean;
	};

	type SeriesRangeSummary = {
		sid: number;
		table: string;
		source: string;
		timeframe: string;
		start_ms: number;
		stop_ms: number;
		has_data: boolean;
		segments: number;
		symbol?: SymbolView;
	};

	// 获取数据
	async function fetchSymbols() {
		symbolsLoading = true;
		const seq = ++symbolsSeq;
		const pageNo = currentPage;
		const rsp = await getApi(`/dev/symbols`, {
			market: selectedMarket,
			symbol: symbolFilter,
			limit: pageSize,
			cursor: pageCursors[pageNo - 1]
		});
		if (seq !== symbolsSeq) return;
		symbols = rsp.items ?? [];
		if (rsp.next_cursor) pageCursors[pageNo] = rsp.next_cursor;
		totalCount = rsp.total;
		if (Array.isArray(rsp.markets)) marketOptions = rsp.markets;
		selectedMarket = rsp.market || '';
		symbolsError = rsp.code !== 200;
		symbolsLoading = false;
	}

	async function fetchDataSources() {
		sourcesLoading = true;
		const [status, catalog] = await Promise.all([
			getApi('/kline/data_sources'),
			getApi('/dev/data_source_capabilities')
		]);
		dataSources = status.data ?? [];
		capabilities = catalog.data ?? [];
		sourcesError = catalog.code !== 200;
		sourcesLoading = false;
	}

	const startRanges = latestOnly();
	async function fetchSeriesRanges() {
		// filters change while older requests are still running: only the newest may fill the table
		const current = startRanges();
		rangesLoading = true;
		rangesError = false;
		const rsp = await getApi('/dev/series_ranges', {
			source: seriesSource,
			table: seriesTable,
			tf: seriesTimeframe,
			sid: Number(seriesSid) || 0,
			has_data: seriesHasData,
			cursor: offsetCursor((seriesPage - 1) * seriesPageSize),
			limit: seriesPageSize
		});
		if (!current()) return;
		seriesRanges = rsp.items ?? [];
		seriesTotal = rsp.total ?? 0;
		rangesError = rsp.code !== 200;
		rangesLoading = false;
	}

	function badgeClass(state: string) {
		if (state === 'ok' || state === 'subscribed') return 'badge-success';
		if (state === 'error') return 'badge-error';
		if (state === 'starting' || state === 'subscribing') return 'badge-warning';
		return 'badge-neutral';
	}

	function opText(op: OpStatus) {
		if (!op || !op.state || op.state === 'idle') return 'idle';
		const bits = [op.state];
		if (op.sid) bits.push(`sid ${op.sid}`);
		if (op.timeframe) bits.push(op.timeframe);
		if (op.rows !== undefined) bits.push(`${op.rows.toLocaleString()} rows`);
		if (op.subs !== undefined) bits.push(`${op.subs} subs`);
		if (op.error) bits.push(op.error);
		return bits.join(' · ');
	}

	function fmtAtMs(ms?: number) {
		return ms ? fmtDateStr(ms, undefined, $displayTimezone) : '-';
	}

	const errorSources = $derived(dataSources.filter((s) => s.health === 'error').length);

	function rangeRows(row: SeriesRangeSummary) {
		const tfSecs = TFToSecs(row.timeframe);
		if (!tfSecs) return '-';
		return Math.round((row.stop_ms - row.start_ms) / 1000 / tfSecs).toLocaleString();
	}

	function applySeriesFilters() {
		seriesPage = 1;
		fetchSeriesRanges();
	}

	// 文本筛选即时生效：停止输入 300ms 后再请求
	let seriesFilterTimer: ReturnType<typeof setTimeout>;
	function queueSeriesFilters() {
		clearTimeout(seriesFilterTimer);
		seriesFilterTimer = setTimeout(applySeriesFilters, 300);
	}

	// 页内视图：覆盖（默认）/ 品种 / 数据源，由 ?tab= 决定
	type View = 'coverage' | 'symbols' | 'sources';
	const view = $derived.by<View>(() => {
		const value = browser ? page.url.searchParams.get('tab') : null;
		return value === 'symbols' || value === 'sources' ? value : 'coverage';
	});
	const viewHref = (value: View) =>
		localizeHref(value === 'coverage' ? '/data' : `/data?tab=${value}`);

	function itemHref(sid: number) {
		return localizeHref(`/data/item?${new URLSearchParams({ id: String(sid) })}`);
	}

	function openRow(event: MouseEvent, href: string) {
		if ((event.target as HTMLElement).closest('a, button')) return;
		void goto(href);
	}

	// 应用筛选
	function applyFilters() {
		currentPage = 1;
		pageCursors = [''];
		fetchSymbols();
	}

	function goSymbolPage(index: number) {
		if (index < 1 || pageCursors[index - 1] === undefined) return;
		currentPage = index;
		fetchSymbols();
	}

	// The assistant sees the data source (or symbol) the person is filtering by.
	const setAgentContext = getContext<SetAgentContext | undefined>(agentContext);
	$effect(() => {
		setAgentContext?.({
			selection:
				pageSelection('data_source', seriesSource.trim()) ??
				pageSelection('symbol', symbolFilter.trim())
		});
		return () => setAgentContext?.({});
	});

	function toggleDrawer() {
		toolsTab = undefined;
		isDrawerOpen = !isDrawerOpen;
	}
	onMount(() => {
		if (page.url.searchParams.has('tools')) {
			// 深链 ?tools=1：打开数据工具并落在下载标签
			toolsTab = 'download';
			isDrawerOpen = true;
		}
		fetchSeriesRanges();
		fetchDataSources();
		fetchSymbols();
	});
</script>

<svelte:head><title>{m.nav_market_data()} · Banbot</title></svelte:head>

{#snippet skeleton(cols: number)}
	{#each [...Array(6).keys()] as row (row)}
		<tr>
			{#each [...Array(cols).keys()] as col (col)}
				<td
					>{#if row === 0 && col === 0}<span class="sr-only" role="status">{m.loading()}</span>{/if}
					<div class="skeleton h-4 w-full max-w-28"></div></td
				>
			{/each}
		</tr>
	{/each}
{/snippet}

{#snippet pager(
	total: number,
	size: number,
	current: number,
	onPage: (i: number) => void,
	onSize: (i: number) => void
)}
	<div class="border-t border-base-300 px-3 py-2 text-[0.8125rem]">
		{@render pagination(total, size, current, onPage, onSize)}
	</div>
{/snippet}

<div class="bb-page">
	<PageHeader title={m.nav_market_data()} description={m.dr_data_desc()}>
		{#snippet actions()}
			{#if maintenanceTaskID}
				<a class="link link-primary text-sm" href={localizeHref(`/tasks?id=${maintenanceTaskID}`)}
					>{m.agent_task_ref({ id: maintenanceTaskID })}</a
				>
			{/if}
			{#if errorSources > 0 && view !== 'sources'}
				<a class="badge badge-soft badge-error" href={viewHref('sources')}
					>{m.dr_sources_error({ count: errorSources })}</a
				>
			{/if}
			<a href={localizeHref('/kline')} target="_blank" rel="noopener" class="btn btn-sm btn-ghost">
				<Icon name="candles" class="size-4" />{m.kline()}
			</a>
			<a class="btn btn-sm" href={localizeHref('/tasks')}>{m.task_center()}</a>
			<button class="btn btn-sm btn-primary" title={m.data_tools()} onclick={toggleDrawer}>
				<Icon name="download" class="size-4" />{m.dr_download_data()}
			</button>
		{/snippet}
		<nav aria-label={m.data()} class="tabs tabs-border">
			<a
				class="tab"
				class:tab-active={view === 'coverage'}
				aria-current={view === 'coverage' ? 'page' : undefined}
				href={viewHref('coverage')}>{m.dr_tab_coverage()}</a
			>
			<a
				class="tab"
				class:tab-active={view === 'symbols'}
				aria-current={view === 'symbols' ? 'page' : undefined}
				href={viewHref('symbols')}>{m.symbols()}</a
			>
			<a
				class="tab"
				class:tab-active={view === 'sources'}
				aria-current={view === 'sources' ? 'page' : undefined}
				href={viewHref('sources')}>{m.advanced_data_source()}</a
			>
		</nav>
	</PageHeader>

	{#if view === 'coverage'}
		<div class="bb-toolbar">
			<input
				class="input input-sm w-28"
				aria-label={m.advanced_data_source()}
				placeholder={m.advanced_data_source()}
				bind:value={seriesSource}
				oninput={queueSeriesFilters}
			/>
			<input
				class="input input-sm w-36"
				aria-label={m.advanced_data_table()}
				placeholder={m.advanced_data_table()}
				bind:value={seriesTable}
				oninput={queueSeriesFilters}
			/>
			<input
				class="input input-sm w-24"
				aria-label={m.timeframe()}
				placeholder={m.timeframe()}
				bind:value={seriesTimeframe}
				oninput={queueSeriesFilters}
			/>
			<input
				class="input input-sm w-24"
				aria-label="SID"
				placeholder="SID"
				inputmode="numeric"
				bind:value={seriesSid}
				oninput={queueSeriesFilters}
			/>
			<select
				class="select select-sm w-36"
				aria-label={m.status()}
				bind:value={seriesHasData}
				onchange={applySeriesFilters}
			>
				<option value="all">{m.status()}: {m.all()}</option>
				<option value="true">{m.advanced_data_covered()}</option>
				<option value="false">{m.advanced_data_known_empty()}</option>
			</select>
		</div>

		<Panel
			title={m.advanced_data_ranges()}
			count={rangesLoading || rangesError ? undefined : seriesTotal}
			flush
		>
			{#snippet actions()}
				<button class="btn btn-ghost btn-xs" onclick={fetchSeriesRanges} disabled={rangesLoading}>
					<Icon name="refresh" class="size-3.5" />{m.refresh()}
				</button>
			{/snippet}
			{#if rangesError && !rangesLoading}
				<EmptyState
					tone="error"
					title={m.advanced_data_coverage_error()}
					description={m.dr_retry_hint()}
				>
					<button class="btn btn-sm" onclick={fetchSeriesRanges}>{m.refresh()}</button>
				</EmptyState>
			{:else if !rangesLoading && seriesRanges.length === 0}
				<EmptyState icon="table" title={m.dr_ranges_empty()} description={m.dr_ranges_empty_desc()}>
					<button class="btn btn-sm" onclick={toggleDrawer}>{m.dr_download_data()}</button>
				</EmptyState>
			{:else}
				<table class="table table-sm">
					<thead>
						<tr>
							<th>{m.symbol()}</th>
							<th>{m.advanced_data_source()}</th>
							<th>{m.timeframe()}</th>
							<th>{m.start_time()} ({$displayTimezone})</th>
							<th>{m.end_time()} ({$displayTimezone})</th>
							<th class="num">{m.advanced_data_estimated_rows()}</th>
							<th class="num">{m.advanced_data_segments()}</th>
							<th>{m.status()}</th>
							<th><span class="sr-only">{m.actions()}</span></th>
						</tr>
					</thead>
					<tbody>
						{#if rangesLoading}
							{@render skeleton(9)}
						{:else}
							{#each seriesRanges as row (rangeKey(row))}
								{@const href = itemHref(row.sid)}
								<tr class="cursor-pointer" onclick={(event) => openRow(event, href)}>
									<td class="whitespace-nowrap">
										<a
											class="block max-w-56 truncate font-medium hover:underline"
											{href}
											title={String(row.symbol?.symbol || row.sid)}
											>{row.symbol?.symbol || row.sid}</a
										>
										<div class="bb-subtle text-xs">
											{row.symbol?.venue || ''}
											{row.symbol?.market || ''}
										</div>
									</td>
									<td class="whitespace-nowrap">
										{row.source}
										<div class="bb-subtle max-w-40 truncate text-xs" title={row.table}>
											{row.table}
										</div>
									</td>
									<td class="font-medium">{row.timeframe}</td>
									<td class="whitespace-nowrap"
										>{fmtDateStr(row.start_ms, undefined, $displayTimezone)}</td
									>
									<td class="whitespace-nowrap"
										>{fmtDateStr(row.stop_ms, undefined, $displayTimezone)}</td
									>
									<td class="num">{rangeRows(row)}</td>
									<td class="num">{row.segments}</td>
									<td
										><span
											class="badge badge-sm badge-soft whitespace-nowrap {row.has_data
												? 'badge-success'
												: 'badge-warning'}"
											>{row.has_data
												? m.advanced_data_covered()
												: m.advanced_data_known_empty()}</span
										></td
									>
									<td class="whitespace-nowrap text-right">
										<a
											class="btn btn-xs btn-ghost"
											href={localizeHref(
												`/data/series?${new URLSearchParams({
													source:
														capabilities.find((item) => item.tables?.[row.timeframe] === row.table)
															?.name ?? row.source,
													sid: String(row.sid),
													tf: row.timeframe,
													...(row.stop_ms - row.start_ms <= 366 * 86400000
														? { start: String(row.start_ms), end: String(row.stop_ms) }
														: {})
												})}`
											)}>{m.view()}</a
										>
										{#if row.source === 'kline' && row.symbol && row.has_data}
											<a
												class="btn btn-xs btn-ghost"
												href={localizeHref(
													`/backtest/new?${dataSearch({
														sid: row.sid,
														timeframe: row.timeframe,
														start_ms: row.start_ms,
														end_ms: row.stop_ms
													})}`
												)}
												title={m.research_new_from_range()}
												aria-label={m.research_new_from_range()}
												><Icon name="trend" class="size-3.5" />{m.backtest()}</a
											>
										{/if}
									</td>
								</tr>
							{/each}
						{/if}
					</tbody>
				</table>
			{/if}
			{#if seriesRanges.length || seriesPage > 1}
				{@render pager(
					seriesTotal,
					seriesPageSize,
					seriesPage,
					(i) => {
						seriesPage = i;
						fetchSeriesRanges();
					},
					(i) => {
						seriesPageSize = i;
						seriesPage = 1;
						fetchSeriesRanges();
					}
				)}
			{/if}
		</Panel>
	{:else if view === 'symbols'}
		<div class="bb-toolbar">
			<select
				class="select select-sm w-40"
				aria-label={m.market()}
				bind:value={selectedMarket}
				onchange={applyFilters}
			>
				<option value="">{m.all_markets()}</option>
				{#each marketOptions as market (market.label)}
					<option value={market.label}>{market.label}</option>
				{/each}
			</select>
			<label class="input input-sm w-full sm:w-72">
				<Icon name="search" class="size-4 bb-subtle" />
				<input
					type="search"
					aria-label={m.search_symbol()}
					placeholder={m.search_symbol()}
					bind:value={symbolFilter}
					oninput={applyFilters}
				/>
			</label>
		</div>

		<Panel
			title={m.symbols()}
			count={symbolsLoading || symbolsError ? undefined : totalCount}
			flush
		>
			{#if symbolsError && !symbolsLoading}
				<EmptyState tone="error" title={m.dr_symbol_failed()} description={m.dr_retry_hint()}>
					<button class="btn btn-sm" onclick={fetchSymbols}>{m.refresh()}</button>
				</EmptyState>
			{:else if !symbolsLoading && !symbols?.length}
				<EmptyState
					icon="search"
					title={m.dr_symbols_empty()}
					description={m.dr_symbols_empty_desc()}
				>
					<button class="btn btn-sm" onclick={toggleDrawer}>{m.dr_download_data()}</button>
				</EmptyState>
			{:else}
				<table class="table table-sm">
					<thead>
						<tr>
							<th>{m.symbol()}</th>
							<th>{m.exchange()}</th>
							<th>{m.market()}</th>
							<th>{m.advanced_data_type()}</th>
							<th>{m.combined()}</th>
							<th>{m.list_time()} ({$displayTimezone})</th>
							<th>{m.delist_time()} ({$displayTimezone})</th>
							<th class="num">ID</th>
						</tr>
					</thead>
					<tbody>
						{#if symbolsLoading && !symbols?.length}
							{@render skeleton(8)}
						{:else}
							{#each symbols as symbol (symbol.sid)}
								{@const href = itemHref(symbol.sid)}
								<tr class="cursor-pointer" onclick={(event) => openRow(event, href)}>
									<td class="whitespace-nowrap"
										><a
											class="block max-w-56 truncate font-medium hover:underline"
											{href}
											title={symbol.symbol}>{symbol.symbol}</a
										></td
									>
									<td>{symbol.venue}</td>
									<td>{symbol.market}</td>
									<td>{symbol.kind}</td>
									<td>{symbol.combined ? m.yes() : ''}</td>
									<td class="whitespace-nowrap"
										>{fmtDateStr(symbol.list_ms, undefined, $displayTimezone)}</td
									>
									<td class="whitespace-nowrap"
										>{fmtDateStr(symbol.delist_ms, undefined, $displayTimezone)}</td
									>
									<td class="num">{symbol.sid}</td>
								</tr>
							{/each}
						{/if}
					</tbody>
				</table>
			{/if}
			{#if symbols?.length || currentPage > 1}
				<div class="border-t border-base-300 px-3 py-2 text-[0.8125rem]">
					<Pagination
						total={totalCount}
						{pageSize}
						page={currentPage}
						hideLast
						onpage={goSymbolPage}
						onsize={(n) => {
							pageSize = n;
							applyFilters();
						}}
					/>
				</div>
			{/if}
		</Panel>
	{:else}
		<Panel
			title={m.advanced_data_capabilities()}
			count={sourcesLoading || sourcesError ? undefined : capabilities.length}
			flush
		>
			{#snippet actions()}
				<button class="btn btn-ghost btn-xs" onclick={fetchDataSources} disabled={sourcesLoading}>
					<Icon name="refresh" class="size-3.5" />{m.refresh()}
				</button>
			{/snippet}
			{#if sourcesError && !sourcesLoading}
				<EmptyState
					tone="error"
					title={m.advanced_data_catalog_error()}
					description={m.dr_retry_hint()}
				>
					<button class="btn btn-sm" onclick={fetchDataSources}>{m.refresh()}</button>
				</EmptyState>
			{:else if !sourcesLoading && capabilities.length === 0}
				<EmptyState icon="table" title={m.advanced_data_catalog_empty()} />
			{:else}
				<table class="table table-sm">
					<thead>
						<tr>
							<th>{m.advanced_data_source()}</th>
							<th>{m.status()}</th>
							<th>{m.timeframe()}</th>
							<th>{m.advanced_data_historical_visibility()}</th>
							<th>{m.download()}</th>
							<th>{m.advanced_data_table()}</th>
							<th>{m.advanced_data_backfill()}</th>
							<th>{m.advanced_data_subscription()}</th>
							<th>{m.advanced_data_registration()}</th>
							<th class="bb-sticky-end"><span class="sr-only">{m.actions()}</span></th>
						</tr>
					</thead>
					<tbody>
						{#if sourcesLoading}
							{@render skeleton(10)}
						{:else}
							{#each capabilities as cap (cap.name)}
								{@const src = dataSources.find((item) => item.name === cap.name)}
								<tr>
									<td class="whitespace-nowrap">
										<div class="font-medium">{cap.name}</div>
										<div
											class="bb-subtle text-xs"
											title={src?.version ? `${m.version()}: ${src.version}` : undefined}
										>
											{[src?.type, src?.version].filter(Boolean).join(' · ')}
										</div>
										{#if src?.duplicate_registrations}
											<div class="text-xs text-warning">
												{m.advanced_data_duplicate({ count: src.duplicate_registrations })}
											</div>
										{/if}
									</td>
									<td
										>{#if src}<span class="badge badge-sm badge-soft {badgeClass(src.health)}"
												>{src.health}</span
											>{:else}-{/if}</td
									>
									<td class="min-w-24 max-w-48 truncate" title={cap.timeframes.join(', ')}
										>{cap.timeframes.join(', ')}</td
									>
									<td
										>{cap.visibility === 'observation'
											? m.advanced_data_observation()
											: m.advanced_data_bar_close()}</td
									>
									<td
										>{cap.download
											? m.advanced_data_downloadable()
											: m.advanced_data_read_only()}</td
									>
									<td>{src?.table || '-'}</td>
									<td class="min-w-40" title={src?.last_backfill?.error || ''}>
										{#if src}
											<div
												class="line-clamp-2 max-w-52 break-words"
												class:text-error={!!src.last_backfill?.error}
											>
												{opText(src.last_backfill)}
											</div>
											<div class="bb-subtle text-xs">
												{fmtAtMs(src.last_backfill?.at_ms)}
											</div>
										{:else}-{/if}
									</td>
									<td class="min-w-40" title={src?.subscription?.error || ''}>
										{#if src}
											<div
												class="line-clamp-2 max-w-52 break-words"
												class:text-error={!!src.subscription?.error}
											>
												{opText(src.subscription)}
											</div>
											<div class="bb-subtle text-xs">
												{fmtAtMs(src.subscription?.at_ms)}
											</div>
										{:else}-{/if}
									</td>
									<td title={src?.register_source}>
										{#if src}
											<div class="whitespace-nowrap">
												{fmtDateStr(src.registered_at_ms, undefined, $displayTimezone)}
											</div>
											<div class="bb-subtle max-w-44 truncate text-xs">
												{src.register_source || '-'}
											</div>
										{:else}-{/if}
									</td>
									<td class="bb-sticky-end text-right">
										<a
											class="btn btn-xs btn-ghost"
											href={localizeHref(
												`/data/series?source=${encodeURIComponent(cap.name)}&tf=${encodeURIComponent(cap.timeframe)}`
											)}>{m.view()}</a
										>
									</td>
								</tr>
							{/each}
						{/if}
					</tbody>
				</table>
			{/if}
		</Panel>
	{/if}
</div>

<DrawerDataTools
	bind:show={isDrawerOpen}
	initialTab={toolsTab}
	onTask={(id) => (maintenanceTaskID = id)}
/>
