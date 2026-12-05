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
  import { equityPoints, inputMatch, returnPoints, type Benchmark, type Line, type TimeWindow } from '$lib/results/research';

  let tasks = $state<ComparisonTask[]>([]);
  let differences = $state<string[]>([]);
  let batchIDs = $state<number[]>([]);
  let selected = $state<number[]>([]);
  let loading = $state(true);
  let error = $state('');
  let benchmark = $state<Benchmark | null>(null);
  let chartLines = $state<Line[]>([]);
  let curveRequest = 0;
  let resultsRequest = 0;
  let checkingResults = $state(false);
  let comparedResults = $state<DeterminismResult | null>(null);
  let resultsError = $state('');
  const benchmarkBounds = $derived((tasks[0]?.inputs.timeWindow as TimeWindow | undefined) ?? null);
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
    curveRequest++;
    resultsRequest++;
    checkingResults = false;
    comparedResults = null;
    resultsError = '';
    benchmark = null;
    chartLines = [];
    loading = true;
    error = '';
    const result = await compareMetrics(ids);
    loading = false;
    if (result.code !== 200) {
      error = result.msg || m.bt_request_failed();
      return;
    }
    tasks = result.data.tasks;
    differences = result.data.differences ?? [];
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

  async function loadBenchmark(value: Benchmark | null) {
    const request = ++curveRequest;
    benchmark = value;
    chartLines = [];
    if (!value) return;
    const lines = await Promise.all(tasks.map(async task => {
      const response = await getApi('/dev/bt_research_curve', { task_id: task.id });
      const points = returnPoints(equityPoints(response.data));
      return { label: `#${task.id}`, points };
    }));
    if (request !== curveRequest) return;
    chartLines = [...lines.filter(line => line.points.length >= 2),
      { label: `${m.research_benchmark()} · ${value.symbol}`, points: value.points }];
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
      <h2 id="backtest-metrics" class="text-lg font-semibold mb-2">{m.bt_metrics()}</h2>
      <div class="overflow-x-auto">
        <table class="table table-sm tabular-nums">
          <thead><tr><th scope="col">{m.bt_metrics()}</th>{#each tasks as task, index (task.id)}
            <th scope="col" class="min-w-32">#{task.id}{#if index === 0} · {m.bt_baseline()}{/if}</th>
          {/each}</tr></thead>
          <tbody>{#each metricFields as metric (metric.key)}
            <tr><th scope="row">{metric.label()}</th>{#each tasks as task, index (task.id)}
              {@const value = task.metrics[metric.key]}
              {@const baseline = tasks[0].metrics[metric.key]}
              {@const delta = value == null || baseline == null ? null : value - baseline}
              <td>
                {value == null ? '—' : `${showNumber(value)}${metric.unit}`}
                {#if index > 0 && delta !== null}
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

    <section aria-labelledby="backtest-assets">
      <h2 id="backtest-assets" class="text-lg font-semibold mb-2">{m.compare_assets()}</h2>
      {#if tasks[0].status === 3 && benchmarkBounds}
        <div class="mb-4 space-y-2">
          {#key tasks.map(task => task.id).join(',')}<BenchmarkControl taskID={tasks[0].id} update={loadBenchmark} />{/key}
          {#if chartLines.length}
            <ResearchChart label={m.research_return()} lines={chartLines} bounds={benchmarkBounds} />
          {:else if benchmark}<p role="status">{m.loading()}</p>{/if}
        </div>
      {/if}
      {#if assetIDs.length >= 2}
        <iframe title={m.compare_assets()} class="h-[520px] w-full border border-base-300"
          src={`${$site.apiHost}/api/dev/compare_assets?ids=${assetIDs.join(',')}`}></iframe>
      {:else}
        <p class="text-sm opacity-70">{m.bt_assets_unavailable()}</p>
      {/if}
    </section>
  {/if}
</div>
