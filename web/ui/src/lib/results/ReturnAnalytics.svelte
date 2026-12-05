<script lang="ts">
  import * as m from '$lib/paraglide/messages.js';
  import { getLocale } from '$lib/paraglide/runtime';
  import ResearchChart from './ResearchChart.svelte';
  import { benchmarkExcess, savedReturnStats } from './return-stats';
  import type { Benchmark, Point, TimeWindow } from './research';

  let {
    dailyEquity, benchmark = null, bounds = null, loading = false, error = '', title
  }: {
    dailyEquity?: Point[] | null;
    benchmark?: Benchmark | null;
    bounds?: TimeWindow | null;
    loading?: boolean;
    error?: string;
    title?: string;
  } = $props();

  const stats = $derived(savedReturnStats(dailyEquity));
  const excess = $derived(dailyEquity && benchmark ? benchmarkExcess(dailyEquity, benchmark.points, bounds) : null);
  const number = new Intl.NumberFormat(getLocale(), { maximumFractionDigits: 4 });
  const chartNumber = new Intl.NumberFormat(getLocale(), { maximumFractionDigits: 2 });
  const monthFormat = new Intl.DateTimeFormat(getLocale(), { month: 'short', timeZone: 'UTC' });
  const months = Array.from({ length: 12 }, (_, i) => monthFormat.format(Date.UTC(2000, i)));
  const monthly = $derived(new Map(stats.status === 'ready' ? stats.monthly.map(row => [row.month, row.value]) : []));
  const years = $derived([...new Set([...monthly.keys()].map(month => month.slice(0, -3)))]);
  const heatmapScale = $derived(Math.max(0, ...[...monthly.values()].map(value => Math.abs(value))));
  const rolling = $derived(stats.status === 'ready' ? stats.rolling.flat() : []);
  const maxBin = $derived(stats.status === 'ready' ? Math.max(0, ...stats.histogram.map(bin => bin.count)) : 0);

  function percent(value: number | null) {
    return value === null ? '—' : `${number.format(value)}%`;
  }

  function heatmapColor(value: number | undefined) {
    if (!value) return undefined;
    const color = value > 0 ? 'var(--color-success)' : 'var(--color-error)';
    return `color-mix(in oklab, ${color} ${12 + 42 * Math.abs(value) / heatmapScale}%, var(--color-base-100))`;
  }

  const utcDay = (time: number) => new Date(time).toISOString().slice(0, 10);
</script>

<section class="min-w-0 space-y-2 text-sm">
  <h3 class="font-semibold">{title ?? m.research_return_stats()}</h3>
  {#if loading}
    <p role="status">{m.loading()}</p>
  {:else if error}
    <p class="break-words text-error" role="alert">{error}</p>
  {:else if stats.status === 'invalid'}
    <p class="text-error" role="alert">{m.research_return_invalid()}</p>
  {:else if stats.status === 'old'}
    <p class="opacity-75">{m.research_return_missing()}</p>
  {:else if stats.status === 'empty'}
    <p class="opacity-75">{m.research_return_insufficient()}</p>
  {:else}
    <dl class="grid grid-cols-2 gap-x-4 gap-y-2 tabular-nums">
      <div><dt>{m.research_return_total()}</dt><dd>{percent(stats.total)}</dd></div>
      <div><dt>{m.research_return_samples()}</dt><dd>{number.format(stats.count)}</dd></div>
      <div><dt>{m.research_return_mean()}</dt><dd>{percent(stats.mean)}</dd></div>
      <div><dt>{m.research_return_volatility()}</dt><dd>{percent(stats.volatility)}</dd></div>
      <div><dt>{m.research_return_positive()}</dt><dd>{percent(stats.positive)}</dd></div>
    </dl>
    {#if benchmark}
      {#if excess}
        <dl class="grid grid-cols-2 gap-x-4 gap-y-2 border-t border-base-300 pt-2 tabular-nums">
          <div class="col-span-2">
            <dt>{m.research_benchmark_overlap()}</dt>
            <dd>{utcDay(excess.start)} → {utcDay(excess.end)} UTC</dd>
          </div>
          <div><dt>{m.research_benchmark_strategy_return()}</dt><dd>{percent(excess.strategyReturn)}</dd></div>
          <div><dt>{m.research_benchmark_hold_return()}</dt><dd>{percent(excess.benchmarkReturn)}</dd></div>
          <div><dt>{m.research_benchmark_excess()}</dt><dd>{number.format(excess.excess)} pp</dd></div>
          <div><dt>{m.research_benchmark_tracking_error()}</dt><dd>{percent(excess.trackingError)}</dd></div>
          <div><dt>{m.research_benchmark_information_ratio()}</dt><dd>{excess.informationRatio === null ? '—' : number.format(excess.informationRatio)}</dd></div>
        </dl>
      {:else}
        <p>{m.research_benchmark_overlap_missing()}</p>
      {/if}
    {/if}
    <details>
      <summary class="cursor-pointer">{m.research_return_methodology()}</summary>
      <p class="mt-1 opacity-75">{m.research_return_basis()}</p>
      {#if benchmark}<p class="mt-1 opacity-75">{m.research_benchmark_excess_basis()}</p>{/if}
    </details>

    <div class="space-y-1 border-t border-base-300 pt-2">
      <h4 class="font-medium">{m.research_return_monthly()}</h4>
      {#if years.length}
        <div class="max-w-full overflow-x-auto" tabindex="0" role="region" aria-label={m.research_return_monthly()}>
          <table class="table table-xs w-max text-center tabular-nums">
            <thead>
              <tr><td></td>{#each months as month, i (i)}<th scope="col">{month}</th>{/each}</tr>
            </thead>
            <tbody>
              {#each years as year (year)}
                <tr>
                  <th scope="row">{year}</th>
                  {#each months as _, i (i)}
                    {@const value = monthly.get(`${year}-${String(i + 1).padStart(2, '0')}`)}
                    <td class="min-w-12 whitespace-nowrap" style:background={heatmapColor(value)}>
                      {value === undefined ? '—' : `${chartNumber.format(value)}%`}
                    </td>
                  {/each}
                </tr>
              {/each}
            </tbody>
          </table>
        </div>
      {:else}
        <p class="opacity-75">{m.research_return_no_samples()}</p>
      {/if}
    </div>

    <div class="min-w-0 space-y-1 border-t border-base-300 pt-2">
      <h4 class="font-medium">{m.research_return_rolling_sharpe()}</h4>
      {#if rolling.length}
        <p class="text-xs tabular-nums">{utcDay(rolling[rolling.length - 1][0])} UTC · {number.format(rolling[rolling.length - 1][1])}</p>
        {#if rolling.length > 1}
          <ResearchChart label={m.research_return_rolling_sharpe()}
            lines={stats.rolling.map(points => ({ label: utcDay(points[0][0]), points }))}
            bounds={[rolling[0][0], rolling[rolling.length - 1][0]]} />
        {/if}
      {:else}
        <p class="opacity-75">{m.research_return_no_samples()}</p>
      {/if}
    </div>

    <div class="space-y-1 border-t border-base-300 pt-2">
      <h4 class="font-medium">{m.research_return_histogram()}</h4>
      {#if maxBin}
        <ul aria-label={m.research_return_histogram()} class="flex h-20 items-end gap-0.5 border-b border-base-300">
          {#each stats.histogram as bin, i (i)}
            {@const label = `${percent(bin.min)} – ${percent(bin.max)}: ${number.format(bin.count)}`}
            <li class="min-w-0 flex-1 bg-primary/70" style:height={`${100 * bin.count / maxBin}%`} title={label}>
              <span class="sr-only">{label}</span>
            </li>
          {/each}
        </ul>
        <div class="flex justify-between gap-2 text-xs tabular-nums">
          <span>{percent(stats.histogram[0].min)}</span>
          <span>{percent(stats.histogram[stats.histogram.length - 1].max)}</span>
        </div>
      {:else}
        <p class="opacity-75">{m.research_return_no_samples()}</p>
      {/if}
    </div>
  {/if}
</section>
