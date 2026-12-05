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
    ['totProfitPct', m.profit_rate, '%'], ['showDrawDownPct', m.max_drawdown, '%'],
    ['orderNum', m.order_num, ''], ['sharpeRatio', m.sharpe_ratio, ''], ['totFee', m.tot_fee, '']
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

<section class="mx-auto w-full max-w-screen-xl space-y-4 px-4 py-6">
  <div class="flex flex-wrap items-center justify-between gap-3">
    <h1 class="text-xl font-semibold">{m.research_trial_report()} <span class="ml-1 font-mono text-sm">{trial}</span></h1>
    <div class="flex flex-wrap gap-2">
      {#if researchTaskID(optimization)}
        <a class="btn btn-sm btn-ghost" href={localizeHref(`${resolve('/(dev)/tasks')}?id=${optimization}`)}>{m.research_source_task({ id: optimization })}</a>
      {/if}
      <a class="btn btn-sm btn-ghost" href={localizeHref(`/optimize?id=${encodeURIComponent(optimization)}`)}>{m.back()}</a>
      <a class="btn btn-sm btn-primary" href={localizeHref(`/backtest/new?${trialSearch(optimization, trial)}`)}>{m.research_trial_new()}</a>
    </div>
  </div>
  {#if loading}<p role="status">{m.loading()}</p>{/if}
  {#if error}<p class="text-error" role="alert">{error}</p>{/if}
  <div class="border-t border-base-300 pt-3">
    <RunProvenance source={detail ? m.u5_provenance_trial_detail() : row ? m.u5_provenance_trial_row() : undefined}
      {...windows} loading={fetchingWindows || loading} {lookupFailed} />
  </div>
  {#if row}
    <p class="break-words text-sm tabular-nums"><span class="font-medium">{m.u5_provenance_parameters()}</span>
      {Object.entries(row.params).map(([name, value]) => `${name}=${value}`).join(', ') || m.u5_provenance_missing()}
    </p>
  {/if}
  {#if detail}
    <p class="text-sm">{m.research_trial_scope()}</p>
    <dl class="grid grid-cols-2 gap-4 border-y border-base-300 py-4 sm:grid-cols-5">
      {#each fields as [key, label, unit] (key)}
        <div><dt class="text-sm">{label()}</dt><dd class="font-semibold tabular-nums">
          {typeof detail[key] === 'number' ? (detail[key] as number).toLocaleString(undefined, { maximumFractionDigits: 3 }) + unit : '—'}
        </dd></div>
      {/each}
    </dl>
    {#if points.length >= 2}
      <ResearchChart label={m.bt_assets()} lines={[{ label: m.bt_assets(), points }]} bounds={[points[0][0], points.at(-1)![0]]} />
    {/if}
    <details>
      <summary class="cursor-pointer">{m.opt_details()}</summary>
      <pre class="mt-2 max-h-96 overflow-auto rounded bg-base-200 p-3 text-xs">{JSON.stringify(detail, null, 2)}</pre>
    </details>
  {/if}
</section>
