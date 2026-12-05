<script lang="ts">
  import { displayTimezone } from '$lib/stores/timezone';
  import { onMount } from 'svelte';
  import {getApi} from '$lib/netio'
  import type { ExSymbol } from '$lib/dev/common';
  import * as m from '../../../lib/paraglide/messages.js';
  import DrawerDataTools from '$lib/dev/DrawerDataTools.svelte';
  import { exchanges, getMarkets } from '$lib/common';
  import {fmtDateStr, TFToSecs} from '$lib/dateutil';
  import { pagination } from '$lib/Snippets.svelte';
  import {localizeHref} from "$lib/paraglide/runtime";
  import { dataSearch } from '$lib/backtest/research';

  // 状态变量
  let symbols: ExSymbol[] = $state([]);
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
  let totalCount = $state(0);
  let currentPage = $state(1);
  let pageSize = $state(20);

  let marketOptions = getMarkets();

  // 工具抽屉状态
  let isDrawerOpen = $state(false);
  let maintenanceTaskID = $state<number>();

  // 筛选条件
  let selectedExchange = $state('');
  let selectedMarket = $state('');
  let symbolFilter = $state('');
  let lastId = $state(0);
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
  }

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
  }

  type SourceCapability = {
    name: string;
    timeframe: string;
    timeframes: string[];
    tables?: Record<string, string>;
    visibility: string;
    download: boolean;
  }

  type SeriesRangeSummary = {
    sid: number;
    table: string;
    source: string;
    timeframe: string;
    start_ms: number;
    stop_ms: number;
    has_data: boolean;
    segments: number;
    symbol?: ExSymbol;
  }

  // 获取数据
  async function fetchSymbols() {
    const rsp = await getApi(`/dev/symbols`, {
      exchange: selectedExchange,
      market: selectedMarket,
      symbol: symbolFilter,
      limit: pageSize,
      after_id: lastId,
    });
    symbols = rsp.data;
    totalCount = rsp.total;
    selectedExchange = rsp.exchange || "";
    selectedMarket = rsp.market || "";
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

  async function fetchSeriesRanges() {
    rangesLoading = true;
    rangesError = false;
    const rsp = await getApi('/dev/series_ranges', {
      source: seriesSource,
      table: seriesTable,
      tf: seriesTimeframe,
      sid: Number(seriesSid) || 0,
      has_data: seriesHasData,
      offset: (seriesPage - 1) * seriesPageSize,
      limit: seriesPageSize,
    });
    seriesRanges = rsp.data ?? [];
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
    if (op.rows !== undefined) bits.push(`${op.rows} rows`);
    if (op.subs !== undefined) bits.push(`${op.subs} subs`);
    if (op.error) bits.push(op.error);
    return bits.join(' · ');
  }

  function rangeRows(row: SeriesRangeSummary) {
    const tfSecs = TFToSecs(row.timeframe);
    if (!tfSecs) return '-';
    return Math.round((row.stop_ms - row.start_ms) / 1000 / tfSecs).toString();
  }

  function applySeriesFilters() {
    seriesPage = 1;
    fetchSeriesRanges();
  }

  // 应用筛选
  function applyFilters() {
      currentPage = 1;
      lastId = 0;
      console.log('applyFilters');
      fetchSymbols();
  }

  // 监听页面变化
  $effect(() => {
    if (currentPage > 1) {
      setTimeout(() => {
        lastId = symbols[symbols.length - 1]?.id || 0;
        fetchSymbols();
      }, 10);
    }
  });

  function toggleDrawer() {
    isDrawerOpen = !isDrawerOpen;
  }
  onMount(() => {
    fetchSeriesRanges()
    fetchDataSources()
    fetchSymbols()
  });
</script>

<div class="container mx-auto p-4">
    <nav aria-label={m.data()} class="mb-4 flex flex-wrap gap-2">
        <a class="btn btn-sm btn-outline" href={localizeHref('/data/series')}>{m.advanced_data_series()}</a>
        <a class="btn btn-sm btn-outline" href={localizeHref('/data/diagnostics')}>{m.u4_derived_title()}</a>
        <a class="btn btn-sm btn-outline" href={localizeHref('/data/diagnostics/audit')}>{m.u4_audit_title()}</a>
    </nav>
    <div class="mb-6">
        <div class="flex items-center justify-between mb-2">
            <h2 class="text-base font-semibold">{m.advanced_data_ranges()}</h2>
            <button class="btn btn-xs btn-outline" onclick={fetchSeriesRanges} disabled={rangesLoading}>{m.refresh()}</button>
        </div>
        <div class="flex flex-wrap items-center gap-2 mb-3">
            <input class="input input-sm w-28" aria-label={m.advanced_data_source()} placeholder={m.advanced_data_source()} bind:value={seriesSource} />
            <input class="input input-sm w-36" aria-label={m.advanced_data_table()} placeholder={m.advanced_data_table()} bind:value={seriesTable} />
            <input class="input input-sm w-24" aria-label={m.timeframe()} placeholder={m.timeframe()} bind:value={seriesTimeframe} />
            <input class="input input-sm w-24" aria-label="SID" placeholder="SID" bind:value={seriesSid} />
            <select class="select select-sm w-32" aria-label={m.status()} bind:value={seriesHasData}>
                <option value="all">{m.all()}</option>
                <option value="true">{m.advanced_data_covered()}</option>
                <option value="false">{m.advanced_data_known_empty()}</option>
            </select>
            <button class="btn btn-sm btn-primary" onclick={applySeriesFilters} disabled={rangesLoading}>{m.query()}</button>
        </div>
        <div class="overflow-x-auto w-full">
            <table class="table table-sm w-full">
                <thead>
                    <tr>
                        <th>{m.advanced_data_source()}</th>
                        <th>{m.advanced_data_table()}</th>
                        <th>{m.timeframe()}</th>
                        <th>{m.symbol()}</th>
                        <th>{m.start_time()} ({$displayTimezone})</th>
                        <th>{m.end_time()} ({$displayTimezone})</th>
                        <th>{m.advanced_data_estimated_rows()}</th>
                        <th>{m.advanced_data_segments()}</th>
                        <th>{m.status()}</th>
                        <th></th>
                    </tr>
                </thead>
                <tbody>
                    {#if rangesLoading}
                        <tr><td colspan="10" role="status">{m.loading()}</td></tr>
                    {:else if rangesError}
                        <tr><td colspan="10" class="text-error" role="alert">{m.advanced_data_coverage_error()}</td></tr>
                    {:else if seriesRanges.length === 0}
                        <tr><td colspan="10" class="text-base-content/60">{m.no_data()}</td></tr>
                    {:else}
                        {#each seriesRanges as row}
                            <tr class="hover:bg-base-300">
                                <td>{row.source}</td>
                                <td>{row.table}</td>
                                <td>{row.timeframe}</td>
                                <td>
                                    <a class="link link-hover" href={localizeHref(`/data/item?${new URLSearchParams({
                                      id: String(row.sid), exchange: row.symbol?.exchange ?? '', market: row.symbol?.market ?? ''
                                    })}`)}>
                                        {row.symbol?.symbol || row.sid}
                                    </a>
                                    <div class="text-xs text-base-content/60">{row.symbol?.exchange || ''} {row.symbol?.market || ''}</div>
                                </td>
                                <td>{fmtDateStr(row.start_ms, undefined, $displayTimezone)}</td>
                                <td>{fmtDateStr(row.stop_ms, undefined, $displayTimezone)}</td>
                                <td>{rangeRows(row)}</td>
                                <td>{row.segments}</td>
                                <td><span class="badge badge-sm {row.has_data ? 'badge-success' : 'badge-warning'}">{row.has_data ? m.advanced_data_covered() : m.advanced_data_known_empty()}</span></td>
                                <td>
                                    <a class="btn btn-xs btn-ghost" href={localizeHref(`/data/series?${new URLSearchParams({
                                      source: capabilities.find((item) => item.tables?.[row.timeframe] === row.table)?.name ?? row.source,
                                      sid: String(row.sid), tf: row.timeframe,
                                      ...(row.stop_ms - row.start_ms <= 366 * 86400000
                                        ? { start: String(row.start_ms), end: String(row.stop_ms) } : {})
                                    })}`)}>{m.view()}</a>
                                    {#if row.source === 'kline' && row.symbol && row.has_data}
                                      <a class="btn btn-xs btn-ghost" href={localizeHref(`/backtest/new?${dataSearch({
                                        sid: row.sid, exchange: row.symbol.exchange, market: row.symbol.market,
                                        timeframe: row.timeframe, start_ms: row.start_ms, end_ms: row.stop_ms
                                      })}`)}>{m.research_new_from_range()}</a>
                                    {/if}
                                </td>
                            </tr>
                        {/each}
                    {/if}
                </tbody>
            </table>
        </div>
        {@render pagination(seriesTotal, seriesPageSize, seriesPage, i => {seriesPage = i; fetchSeriesRanges()}, i => {seriesPageSize = i; seriesPage = 1; fetchSeriesRanges()})}
    </div>

    <div class="mb-6">
        <div class="flex items-center justify-between mb-2">
            <h2 class="text-base font-semibold">{m.advanced_data_capabilities()}</h2>
            <button class="btn btn-xs btn-outline" onclick={fetchDataSources} disabled={sourcesLoading}>{m.refresh()}</button>
        </div>
        <div class="overflow-x-auto w-full">
            <table class="table table-sm w-full">
                <thead>
                    <tr>
                        <th>{m.advanced_data_source()}</th>
                        <th>{m.status()}</th>
                        <th>{m.version()}</th>
                        <th>{m.timeframe()}</th>
                        <th>{m.advanced_data_historical_visibility()}</th>
                        <th>{m.download()}</th>
                        <th>{m.advanced_data_table()}</th>
                        <th>{m.advanced_data_backfill()}</th>
                        <th>{m.advanced_data_subscription()}</th>
                        <th>{m.advanced_data_registration()}</th>
                        <th></th>
                    </tr>
                </thead>
                <tbody>
                    {#if sourcesLoading}
                        <tr><td colspan="11" role="status">{m.loading()}</td></tr>
                    {:else if sourcesError}
                        <tr><td colspan="11" class="text-error" role="alert">{m.advanced_data_catalog_error()}</td></tr>
                    {:else if capabilities.length === 0}
                        <tr><td colspan="11" class="text-base-content/60">{m.advanced_data_catalog_empty()}</td></tr>
                    {:else}
                        {#each capabilities as cap (cap.name)}
                            {@const src = dataSources.find((item) => item.name === cap.name)}
                            <tr class="hover:bg-base-300">
                                <td>
                                    <div class="font-medium">{cap.name}</div>
                                    <div class="text-xs text-base-content/60">{src?.type ?? ''}</div>
                                    {#if src?.duplicate_registrations}
                                        <div class="text-xs text-warning">{m.advanced_data_duplicate({ count: src.duplicate_registrations })}</div>
                                    {/if}
                                </td>
                                <td>{#if src}<span class="badge badge-sm {badgeClass(src.health)}">{src.health}</span>{:else}–{/if}</td>
                                <td>{src?.version || '–'}</td>
                                <td class="min-w-36">{cap.timeframes.join(', ')}</td>
                                <td>{cap.visibility === 'observation' ? m.advanced_data_observation() : m.advanced_data_bar_close()}</td>
                                <td>{cap.download ? m.advanced_data_downloadable() : m.advanced_data_read_only()}</td>
                                <td>{src?.table || '–'}</td>
                                <td title={src?.last_backfill?.error || ''}>
                                    {#if src}
                                    <div>{opText(src.last_backfill)}</div>
                                    <div class="text-xs text-base-content/60">{fmtDateStr(src.last_backfill?.at_ms ?? 0, undefined, $displayTimezone)}</div>
                                    {:else}–{/if}
                                </td>
                                <td title={src?.subscription?.error || ''}>
                                    {#if src}
                                    <div>{opText(src.subscription)}</div>
                                    <div class="text-xs text-base-content/60">{fmtDateStr(src.subscription?.at_ms ?? 0, undefined, $displayTimezone)}</div>
                                    {:else}–{/if}
                                </td>
                                <td title={src?.register_source}>
                                    {#if src}
                                    <div>{fmtDateStr(src.registered_at_ms, undefined, $displayTimezone)}</div>
                                    <div class="text-xs text-base-content/60 truncate max-w-64">{src.register_source || '-'}</div>
                                    {:else}–{/if}
                                </td>
                                <td>
                                    <a class="btn btn-xs btn-ghost" href={localizeHref(`/data/series?source=${encodeURIComponent(cap.name)}&tf=${encodeURIComponent(cap.timeframe)}`)}>{m.view()}</a>
                                </td>
                            </tr>
                        {/each}
                    {/if}
                </tbody>
            </table>
        </div>
    </div>

    <div class="mb-4 flex flex-wrap items-center justify-between gap-2">
        <div class="grid min-w-0 flex-1 basis-72 grid-cols-2 gap-2 lg:flex">
            <select
                class="select w-full"
                bind:value={selectedExchange}
                onchange={applyFilters}
            >
                <option value="">{m.all_exchanges()}</option>
                {#each exchanges as exchange}
                    <option value={exchange}>{exchange}</option>
                {/each}
            </select>

            <select
                class="select w-full"
                bind:value={selectedMarket}
                onchange={applyFilters}
            >
                <option value="">{m.all_markets()}</option>
                {#each marketOptions as market}
                    <option value={market.value}>{market.title}</option>
                {/each}
            </select>

            <input
                type="text"
                placeholder={m.search_symbol()}
                class="input col-span-2 w-full min-w-0 max-w-lg"
                bind:value={symbolFilter}
                oninput={applyFilters}
            />
        </div>

        <div class="flex items-center gap-2">
            <a href={localizeHref("/kline")} target="_blank" class="btn btn-primary btn-outline m-1">{m.kline()}</a>
            {#if maintenanceTaskID}
              <a class="link link-primary self-center text-sm" href={localizeHref(`/tasks?id=${maintenanceTaskID}`)}>{m.agent_task_ref({ id: maintenanceTaskID })}</a>
            {/if}
            <button class="btn btn-primary m-1" onclick={toggleDrawer}>{m.tools()}</button>
        </div>
    </div>

    <div class="overflow-x-auto w-full" style="min-height: 24rem;">
        <table class="table table-zebra w-full">
            <thead>
                <tr>
                    <th>ID</th>
                    <th>{m.exchange()}</th>
                    <th>{m.exg_real()}</th>
                    <th>{m.market()}</th>
                    <th>{m.symbol()}</th>
                    <th>{m.combined()}</th>
                    <th>{m.list_time()}({$displayTimezone})</th>
                    <th>{m.delist_time()}({$displayTimezone})</th>
                    <th>-</th>
                </tr>
            </thead>
            <tbody>
                {#each symbols as symbol}
                    <tr class="hover:bg-base-300">
                        <td>{symbol.id}</td>
                        <td>{symbol.exchange}</td>
                        <td>{symbol.exg_real}</td>
                        <td>{symbol.market}</td>
                        <td>{symbol.symbol}</td>
                        <td>{symbol.combined ? m.yes() : ''}</td>
                        <td>{fmtDateStr(symbol.list_ms, undefined, $displayTimezone)}</td>
                        <td>{fmtDateStr(symbol.delist_ms, undefined, $displayTimezone)}</td>
                        <td>
                            <a href={localizeHref(`/data/item?${new URLSearchParams({
                              id: String(symbol.id), exchange: symbol.exchange, market: symbol.market
                            })}`)} class="btn btn-xs btn-info btn-outline">{m.details()}</a>
                        </td>
                    </tr>
                {/each}
            </tbody>
        </table>
    </div>

    {@render pagination(totalCount, pageSize, currentPage, i => {currentPage = i}, i => {pageSize = i})}
</div>

<DrawerDataTools bind:show={isDrawerOpen} onTask={(id) => maintenanceTaskID = id} />
