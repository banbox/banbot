<script lang="ts">
  import { onMount } from 'svelte';
  import { page } from '$app/state';
  import { site } from '$lib/stores/site';
  import { displayTimezone } from '$lib/stores/timezone';
  import { fmtDateStr } from '$lib/dateutil';
  import { localizeHref } from '$lib/paraglide/runtime';
  import * as m from '$lib/paraglide/messages.js';
  import { backtestBatch, cancelled, compareBacktestResults, compareLimit, compareMetrics, type ComparisonTask, type DeterminismResult } from '$lib/backtest/api';
  import { canCompareResults, comparisonIDs } from '$lib/backtest/comparison';
  import { getApi } from '$lib/netio';
  import ResearchChart from '$lib/results/ResearchChart.svelte';
  import BenchmarkControl from '$lib/results/BenchmarkControl.svelte';
  import ReportDownload from '$lib/results/ReportDownload.svelte';
  import ReturnAnalytics from '$lib/results/ReturnAnalytics.svelte';
  import { equityPoints, inputMatch, returnPoints, type Benchmark, type Curve, type Line, type TimeWindow } from '$lib/results/research';
  import type { ExportRow } from '$lib/results/report-download';
  import { benchmarkExcess, savedReturnStats } from '$lib/results/return-stats';

  type SavedCurve = { data: Curve | null; error?: string };

  let tasks = $state<ComparisonTask[]>([]);
  let differences = $state<string[]>([]);
  let batchIDs = $state<number[]>([]);
  let selected = $state<number[]>([]);
  let loading = $state(true);
  let error = $state('');
  let benchmark = $state<Benchmark | null>(null);
  let curves = $state<Partial<Record<number, SavedCurve>>>({});
  let curveRequest = $state(0);
  let resultsRequest = 0;
  let checkingResults = $state(false);
  let comparedResults = $state<DeterminismResult | null>(null);
  let resultsError = $state('');
  const chartLines = $derived.by((): Line[] => {
    if (!benchmark) return [];
    return [
      ...tasks.map(task => ({
        label: `#${task.id}`,
        points: returnPoints(equityPoints(curves[task.id]?.data))
      })).filter(line => line.points.length >= 2),
      { label: `${m.research_benchmark()} · ${benchmark.symbol}`, points: benchmark.points }
    ];
  });
  const assetIDs = $derived(tasks.filter(task => task.hasAssets).map(task => task.id));
  const inputFields = [
    ['strategies', m.strategy], ['strategyVersion', m.bt_strategy_version], ['timeWindow', m.time_range],
    ['binaryVersion', m.research_binary_version], ['configFingerprint', m.research_config_hash], ['inputFingerprint', m.research_input_hash],
    ['dataSource', m.bt_data_source], ['fees', m.bt_costs], ['periods', m.time_period], ['pairs', m.symbol],
    ['parameters', m.bt_parameters], ['separate', m.bt_separate_policies]
  ] as const;
  const metricFields = [
    { key: 'profitRate', label: m.profit_rate, unit: '%', direction: 1 },
    { key: 'maxDrawdown', label: m.max_drawdown, unit: '%', direction: -1 },
    { key: 'sharpe', label: m.sharpe_ratio, unit: '', direction: 1 },
    { key: 'sortinoRatio', label: m.sortino_ratio, unit: '', direction: 1 },
    { key: 'winRate', label: m.win_rate, unit: '%', direction: 1 },
    { key: 'orderNum', label: m.order_num, unit: '', direction: 0 },
    { key: 'totFee', label: m.tot_fee, unit: '', direction: 0 }
  ];
  const metrics = $derived(metricFields.map(metric => ({
    ...metric,
    cells: tasks.map((task, index) => {
      const value = task.metrics[metric.key] ?? null;
      const baseline = tasks[0].metrics[metric.key];
      return {
        taskID: task.id,
        value,
        delta: index === 0 || value === null || baseline == null ? null : value - baseline
      };
    })
  })));
  const metricExport = $derived(metrics.flatMap(metric => metric.cells.map(cell => ({
    metric: metric.key,
    unit: metric.unit,
    task_id: cell.taskID,
    value: cell.value,
    baseline_task_id: tasks[0].id,
    delta_from_baseline: cell.delta
  }))));

  onMount(async () => {
    const batch = page.url.searchParams.get('batch');
    let ids = page.url.searchParams.get('ids') ?? '';
    if (batch) {
      const result = await backtestBatch(batch);
      if (result.code !== 200) {
        error = result.msg || m.bt_request_failed();
        loading = false;
        return;
      }
      batchIDs = result.data;
      selected = batchIDs.slice(0, compareLimit);
      ids = selected.join(',');
    }
    const validIDs = comparisonIDs(ids);
    if (validIDs === null) {
      error = m.bt_compare_limit();
      loading = false;
      return;
    }
    await loadMetrics(validIDs);
  });

  async function loadMetrics(ids: string) {
    const request = ++curveRequest;
    resultsRequest++;
    checkingResults = false;
    comparedResults = null;
    resultsError = '';
    benchmark = null;
    curves = {};
    tasks = [];
    loading = true;
    error = '';
    const result = await compareMetrics(ids);
    if (request !== curveRequest) return;
    loading = false;
    if (result.code !== 200) {
      error = result.msg || m.bt_request_failed();
      return;
    }
    tasks = result.data.tasks;
    differences = result.data.differences ?? [];
    await Promise.all(tasks.filter(task => task.status === 3).map(task => loadCurve(task.id, request)));
  }

  async function checkResults() {
    if (!canCompareResults(tasks)) return;
    const request = ++resultsRequest;
    checkingResults = true;
    comparedResults = null;
    resultsError = '';
    const response = await compareBacktestResults(tasks[0].id, tasks[1].id);
    if (request !== resultsRequest) return;
    checkingResults = false;
    if (response.code === 200) comparedResults = response.data;
    else resultsError = response.msg || m.bt_request_failed();
  }

  async function loadCurve(id: number, request: number) {
    const response = await getApi('/dev/bt_research_curve', { task_id: id });
    if (request !== curveRequest) return;
    curves[id] = response.code === 200
      ? { data: response.data }
      : { data: null, error: response.msg || m.bt_request_failed() };
  }

  function timeWindow(task: ComparisonTask): TimeWindow | null {
    const value = task.inputs.timeWindow;
    return Array.isArray(value) && value.length === 2 &&
      value.every(time => typeof time === 'number' && Number.isFinite(time)) && value[0] < value[1]
      ? [value[0], value[1]] : null;
  }

  async function loadReturnExport(): Promise<ExportRow[]> {
    const rows: ExportRow[] = [];
    for (const task of tasks) {
      const equity = curves[task.id]?.data?.dailyEquity;
      const stats = savedReturnStats(equity);
      if (stats.status !== 'ready' || !equity) continue;
      const task_id = task.id;
      const summary = {
        total_return_pct: stats.total,
        daily_return_count: stats.count,
        mean_daily_return_pct: stats.mean,
        daily_volatility_pct: stats.volatility,
        positive_days_pct: stats.positive
      };
      for (const [metric, value] of Object.entries(summary)) rows.push({ task_id, metric, value });
      for (const { month, value } of stats.monthly) rows.push({ task_id, metric: 'monthly_return_pct', month_utc: month, value });
      for (const [time, value] of stats.rolling.flat()) {
        rows.push({ task_id, metric: 'rolling_30_day_sharpe', end_utc: new Date(time).toISOString(), value });
      }
      for (const { min, max, count } of stats.histogram) {
        rows.push({ task_id, metric: 'daily_return_histogram_count', min_pct: min, max_pct: max, value: count });
      }
      const excess = benchmark && benchmarkExcess(equity, benchmark.points, timeWindow(task));
      if (benchmark && excess) {
        const identity = {
          task_id, exchange: benchmark.exchange, market: benchmark.market, symbol: benchmark.symbol,
          start_utc: new Date(excess.start).toISOString(), end_utc: new Date(excess.end).toISOString()
        };
        const metrics = {
          strategy_return_pct: excess.strategyReturn,
          buy_hold_return_pct: excess.benchmarkReturn,
          excess_return_pp: excess.excess,
          aligned_daily_return_count: excess.activeCount,
          annualized_tracking_error_pct: excess.trackingError,
          annualized_information_ratio: excess.informationRatio
        };
        for (const [metric, value] of Object.entries(metrics)) rows.push({ ...identity, metric, value });
      }
    }
    return rows;
  }

  function showInput(key: string, value: unknown, timezone: string) {
    if (value === null || value === undefined || value === '') return '—';
    if (key === 'timeWindow' && Array.isArray(value)) {
      return value.map(ms => fmtDateStr(ms, 'YYYY-MM-DD HH:mm:ss', timezone)).join(' → ');
    }
    if (typeof value === 'boolean') return value ? m.yes() : m.no();
    return typeof value === 'object' ? JSON.stringify(value, null, 2) : String(value);
  }

  function showStatus(status: number) {
    switch (status) {
      case 1: return m.pending();
      case 2: return m.running();
      case 3: return m.bt_completed();
      case 4: return m.bt_failed();
      case cancelled: return m.bt_cancelled();
      default: return '—';
    }
  }

  function showNumber(value: number) {
    return new Intl.NumberFormat(undefined, { maximumFractionDigits: 4 }).format(value);
  }
</script>

<div class="container mx-auto max-w-[1500px] px-4 py-6 space-y-6">
  <div class="flex flex-wrap items-center justify-between gap-3">
    <h1 class="text-2xl font-bold">{m.bt_compare()}</h1>
    <a class="btn btn-outline btn-sm" href={localizeHref('/backtest')}>{m.backtest_history()}</a>
  </div>

  {#if batchIDs.length > compareLimit}
    <fieldset class="flex flex-wrap items-center gap-3 text-sm">
      <legend class="font-medium mb-2">{m.bt_compare_limit()}</legend>
      {#each batchIDs as id (id)}
        <label class="flex items-center gap-1.5">
          <input class="checkbox checkbox-sm" type="checkbox" value={id} bind:group={selected}
            disabled={loading || (selected.length >= compareLimit && !selected.includes(id))}/>
          #{id}
        </label>
      {/each}
      <button class="btn btn-primary btn-sm" disabled={loading || selected.length < 2} onclick={() => loadMetrics(selected.join(','))}>{m.bt_compare()}</button>
    </fieldset>
  {/if}

  {#if loading}<p role="status">{m.loading()}</p>{/if}
  {#if error}<p class="text-error" role="alert">{error}</p>{/if}

  {#if tasks.length}
    {@const benchmarkBounds = timeWindow(tasks[0])}
    {#if canCompareResults(tasks) && !loading && !error}
      <div class="space-y-2">
        <button type="button" class="btn btn-outline btn-sm" disabled={checkingResults} onclick={checkResults}>
          {m.bt_check_results()}
        </button>
        {#if checkingResults}<p role="status">{m.loading()}</p>{/if}
        {#if resultsError}<p class="text-error" role="alert">{resultsError}</p>{/if}
        {#if comparedResults}
          <p role="status">{comparedResults.equal ? m.bt_results_equal() : m.bt_results_differ()}
            <span class="text-xs opacity-70">v{comparedResults.version}</span>
          </p>
          {#if comparedResults.difference}
            <code class="break-all">{comparedResults.difference.path}</code>
            <dl class="grid gap-x-4 gap-y-1 text-sm sm:grid-cols-[auto_minmax(0,1fr)]">
              {#each [comparedResults.difference.left, comparedResults.difference.right] as value, i (i)}
                <dt>#{tasks[i].id}</dt>
                <dd class="break-all font-mono">{value ? value.json + (value.truncated ? '…' : '') : m.bt_result_missing()}</dd>
              {/each}
            </dl>
          {/if}
        {/if}
      </div>
    {/if}
    <section aria-labelledby="backtest-inputs">
      <h2 id="backtest-inputs" class="text-lg font-semibold mb-2">{m.bt_input_differences()}</h2>
      <div class="overflow-x-auto">
        <table class="table table-sm">
          <thead><tr><th scope="col">{m.configuration()}</th>{#each tasks as task (task.id)}
            <th scope="col" class="min-w-32"><a class="link link-primary" href={localizeHref(`/backtest/item?id=${task.id}`)}>#{task.id}</a></th>
          {/each}</tr></thead>
          <tbody>
            <tr><th scope="row">{m.status()}</th>{#each tasks as task (task.id)}<td>{showStatus(task.status)}</td>{/each}</tr>
            {#each inputFields as [key, label] (key)}
              <tr class={differences.includes(key) ? 'bg-warning/10' : ''}>
                <th scope="row">{label()}{#if differences.includes(key)}<span class="sr-only"> {m.bt_different()}</span>{/if}</th>
                {#each tasks as task (task.id)}
                  {@const match = inputMatch(tasks[0].inputs.inputFingerprint, task.inputs.inputFingerprint)}
                  <td><div class="max-h-40 overflow-auto whitespace-pre-wrap break-all">{showInput(key, task.inputs[key], $displayTimezone)}</div>
                    {#if key === 'inputFingerprint' && task.id !== tasks[0].id && match !== null}
                      <span class="text-xs">{match ? m.research_input_same() : m.research_input_different()}</span>
                    {/if}
                  </td>
                {/each}
              </tr>
            {/each}
          </tbody>
        </table>
      </div>
      <p class="mt-2 text-sm opacity-75">{m.research_input_scope()}</p>
      {#if tasks.some(task => task.inputs.inputFingerprint == null)}
        <p class="mt-1 text-sm opacity-75">{m.research_missing_snapshot()}</p>
      {/if}
    </section>

    <section aria-labelledby="backtest-metrics">
      <div class="mb-2 flex flex-wrap items-center justify-between gap-2">
        <h2 id="backtest-metrics" class="text-lg font-semibold">{m.bt_metrics()}</h2>
        <ReportDownload filename={`backtest-compare-${tasks.map(task => task.id).join('-')}-metrics`} rows={metricExport} />
      </div>
      <div class="overflow-x-auto">
        <table class="table table-sm tabular-nums">
          <thead><tr><th scope="col">{m.bt_metrics()}</th>{#each tasks as task, index (task.id)}
            <th scope="col" class="min-w-32">#{task.id}{#if index === 0} · {m.bt_baseline()}{/if}</th>
          {/each}</tr></thead>
          <tbody>{#each metrics as metric (metric.key)}
            <tr><th scope="row">{metric.label()}</th>{#each metric.cells as { taskID, value, delta } (taskID)}
              <td>
                {value == null ? '—' : `${showNumber(value)}${metric.unit}`}
                {#if delta !== null}
                  <span class="ml-1 text-xs" class:text-success={delta * metric.direction > 0} class:text-error={delta * metric.direction < 0}>
                    ({delta > 0 ? '+' : ''}{showNumber(delta)}{metric.unit === '%' ? ' pp' : ''})
                  </span>
                {/if}
              </td>
            {/each}</tr>
          {/each}</tbody>
        </table>
      </div>
    </section>

    <section aria-labelledby="backtest-returns" class="min-w-0 space-y-3">
      <div class="flex flex-wrap items-center justify-between gap-2">
        <h2 id="backtest-returns" class="text-lg font-semibold">{m.research_return_stats()}</h2>
        {#if tasks.some(task => curves[task.id]?.data?.dailyEquity?.length)}
          <ReportDownload filename={`backtest-compare-${tasks.map(task => task.id).join('-')}-returns`}
            label={m.research_export_returns()} load={loadReturnExport} />
        {/if}
      </div>
      {#if tasks[0].status === 3 && benchmarkBounds}
        {#key curveRequest}
          {@const request = curveRequest}
          <BenchmarkControl taskID={tasks[0].id} update={value => {
            if (request === curveRequest) benchmark = value;
          }} />
        {/key}
        {#if chartLines.length}
          <ResearchChart label={m.research_return()} lines={chartLines} bounds={benchmarkBounds} />
        {/if}
      {/if}
      <div class="grid gap-3 sm:grid-cols-2 lg:grid-cols-3">
        {#each tasks as task (task.id)}
          <div class="min-w-0 border border-base-300 p-3">
            <ReturnAnalytics title={`#${task.id}`} dailyEquity={curves[task.id]?.data?.dailyEquity}
              {benchmark} bounds={timeWindow(task)} loading={task.status === 3 && !curves[task.id]}
              error={curves[task.id]?.error} />
          </div>
        {/each}
      </div>
    </section>

    <section aria-labelledby="backtest-assets">
      <h2 id="backtest-assets" class="text-lg font-semibold mb-2">{m.compare_assets()}</h2>
      {#if assetIDs.length >= 2}
        <iframe title={m.compare_assets()} class="h-[520px] w-full border border-base-300"
          src={`${$site.apiHost}/api/dev/compare_assets?ids=${assetIDs.join(',')}`}></iframe>
      {:else}
        <p class="text-sm opacity-70">{m.bt_assets_unavailable()}</p>
      {/if}
    </section>
  {/if}
</div>
