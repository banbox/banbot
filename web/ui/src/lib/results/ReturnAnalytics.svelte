<script lang="ts">
	import * as m from '$lib/paraglide/messages.js';
	import { getLocale } from '$lib/paraglide/runtime';
	import ResearchChart from './ResearchChart.svelte';
	import { annualReturnView, benchmarkExcess, savedReturnStats } from './return-stats';
	import type { Benchmark, Curve, TimeWindow } from './research';

	let {
		report,
		benchmark = null,
		bounds = null,
		loading = false,
		error = '',
		title
	}: {
		/** A backtest report (detail.json) or its research curve: dailyReturns, annualDays, annualReturn*. */
		report?: Curve | null;
		benchmark?: Benchmark | null;
		bounds?: TimeWindow | null;
		loading?: boolean;
		error?: string;
		title?: string;
	} = $props();

	const stats = $derived(savedReturnStats(report?.dailyReturns, report?.annualDays));
	const annual = $derived(annualReturnView(report));
	const excess = $derived(
		report?.dailyEquity && benchmark
			? benchmarkExcess(report.dailyEquity, benchmark.points, report.annualDays, bounds)
			: null
	);
	const annualReasons: Record<string, () => string> = {
		no_observations: m.research_annual_reason_no_observations,
		too_short: m.research_annual_reason_too_short,
		total_loss: m.research_annual_reason_total_loss,
		no_annual_days: m.research_annual_reason_no_annual_days,
		overflow: m.research_annual_reason_overflow
	};
	const number = new Intl.NumberFormat(getLocale(), { maximumFractionDigits: 4 });
	const chartNumber = new Intl.NumberFormat(getLocale(), { maximumFractionDigits: 2 });
	const monthFormat = new Intl.DateTimeFormat(getLocale(), { month: 'short', timeZone: 'UTC' });
	const months = Array.from({ length: 12 }, (_, i) => monthFormat.format(Date.UTC(2000, i)));
	const monthly = $derived(
		new Map(stats.status === 'ready' ? stats.monthly.map((row) => [row.month, row.value]) : [])
	);
	const years = $derived([...new Set([...monthly.keys()].map((month) => month.slice(0, -3)))]);
	const heatmapScale = $derived(
		Math.max(0, ...[...monthly.values()].map((value) => Math.abs(value)))
	);
	const rolling = $derived(stats.status === 'ready' ? stats.rolling : []);
	const maxBin = $derived(
		stats.status === 'ready' ? Math.max(0, ...stats.histogram.map((bin) => bin.count)) : 0
	);

	function percent(value: number | null) {
		return value === null ? '-' : `${number.format(value)}%`;
	}

	function heatmapColor(value: number | undefined) {
		if (!value) return undefined;
		const color = value > 0 ? 'var(--color-success)' : 'var(--color-error)';
		return `color-mix(in oklab, ${color} ${12 + (42 * Math.abs(value)) / heatmapScale}%, var(--color-base-100))`;
	}

	const utcDay = (time: number) => new Date(time).toISOString().slice(0, 10);
</script>

<section class="flex min-w-0 flex-col gap-3 text-[0.8125rem]">
	<h3 class="text-sm font-semibold break-all">{title ?? m.research_return_stats()}</h3>
	{#if loading}
		<div class="flex flex-col gap-2" role="status" aria-label={m.loading()}>
			<div class="skeleton h-4 w-2/3"></div>
			<div class="skeleton h-4 w-1/2"></div>
			<div class="skeleton h-4 w-3/5"></div>
		</div>
	{:else if error}
		<p class="break-words text-error" role="alert">{error}</p>
	{:else if stats.status === 'invalid'}
		<p class="text-error" role="alert">{m.research_return_invalid()}</p>
	{:else if stats.status === 'old'}
		<p class="bb-muted">{m.research_return_missing()}</p>
	{:else if stats.status === 'empty'}
		<p class="bb-muted">{m.research_return_insufficient()}</p>
	{:else}
		<dl class="stat-grid">
			<div>
				<dt>{m.research_return_total()}</dt>
				<dd class:up={stats.total > 0} class:down={stats.total < 0}>{percent(stats.total)}</dd>
			</div>
			<div>
				<dt>{m.research_return_annual()}</dt>
				{#if annual.status === 'ready'}
					<dd class:up={annual.pct > 0} class:down={annual.pct < 0}>{percent(annual.pct)}</dd>
					<dd class="bb-subtle text-xs font-normal">
						{m.research_return_annual_obs({ days: annual.days })}
					</dd>
				{:else}
					<dd>-</dd>
					<dd class="bb-subtle text-xs font-normal">
						{annual.status === 'old'
							? m.research_return_missing()
							: (annualReasons[annual.reason] ?? m.research_annual_reason_unknown)()}
					</dd>
				{/if}
			</div>
			<div>
				<dt>{m.research_return_samples()}</dt>
				<dd>{number.format(stats.count)}</dd>
			</div>
			<div>
				<dt>{m.research_return_mean()}</dt>
				<dd>{percent(stats.mean)}</dd>
			</div>
			<div>
				<dt>{m.research_return_volatility()}</dt>
				<dd>{percent(stats.volatility)}</dd>
			</div>
			<div>
				<dt>{m.research_return_positive()}</dt>
				<dd>{percent(stats.positive)}</dd>
			</div>
		</dl>
		{#if benchmark}
			{#if excess}
				<dl class="stat-grid border-t border-base-300 pt-3">
					<div class="col-span-full">
						<dt>{m.research_benchmark_overlap()}</dt>
						<dd>{utcDay(excess.start)} – {utcDay(excess.end)} UTC</dd>
					</div>
					<div>
						<dt>{m.research_benchmark_strategy_return()}</dt>
						<dd>{percent(excess.strategyReturn)}</dd>
					</div>
					<div>
						<dt>{m.research_benchmark_hold_return()}</dt>
						<dd>{percent(excess.benchmarkReturn)}</dd>
					</div>
					<div>
						<dt>{m.research_benchmark_excess()}</dt>
						<dd class:up={excess.excess > 0} class:down={excess.excess < 0}>
							{number.format(excess.excess)} pp
						</dd>
					</div>
					<div>
						<dt>{m.research_benchmark_tracking_error()}</dt>
						<dd>{percent(excess.trackingError)}</dd>
					</div>
					<div>
						<dt>{m.research_benchmark_information_ratio()}</dt>
						<dd>
							{excess.informationRatio === null ? '-' : number.format(excess.informationRatio)}
						</dd>
					</div>
				</dl>
			{:else}
				<p class="bb-muted">{m.research_benchmark_overlap_missing()}</p>
			{/if}
		{/if}

		<div class="flex flex-col gap-1.5 border-t border-base-300 pt-3">
			<h4 class="text-xs font-semibold">{m.research_return_monthly()}</h4>
			{#if years.length}
				<div
					class="max-w-full overflow-x-auto"
					tabindex="0"
					role="region"
					aria-label={m.research_return_monthly()}
				>
					<table class="table table-xs w-max text-center">
						<thead>
							<tr
								><td></td>{#each months as month, i (i)}<th scope="col">{month}</th>{/each}</tr
							>
						</thead>
						<tbody>
							{#each years as year (year)}
								<tr>
									<th scope="row">{year}</th>
									{#each [...months.keys()] as i (i)}
										{@const value = monthly.get(`${year}-${String(i + 1).padStart(2, '0')}`)}
										<td
											class="min-w-12 whitespace-nowrap"
											class:bb-subtle={value === undefined}
											style:background={heatmapColor(value)}
										>
											{value === undefined ? '-' : `${chartNumber.format(value)}%`}
										</td>
									{/each}
								</tr>
							{/each}
						</tbody>
					</table>
				</div>
			{:else}
				<p class="bb-muted">{m.research_return_no_samples()}</p>
			{/if}
		</div>

		<div class="flex min-w-0 flex-col gap-1.5 border-t border-base-300 pt-3">
			<h4 class="text-xs font-semibold">{m.research_return_rolling_sharpe()}</h4>
			{#if rolling.length}
				<p class="bb-muted text-xs tabular-nums">
					{utcDay(rolling[rolling.length - 1][0])} UTC · {number.format(
						rolling[rolling.length - 1][1]
					)}
				</p>
				{#if rolling.length > 1}
					<ResearchChart
						label={m.research_return_rolling_sharpe()}
						lines={[{ label: m.research_return_rolling_sharpe(), points: rolling }]}
						bounds={[rolling[0][0], rolling[rolling.length - 1][0]]}
					/>
				{/if}
			{:else}
				<p class="bb-muted">{m.research_return_no_samples()}</p>
			{/if}
		</div>

		<div class="flex flex-col gap-1.5 border-t border-base-300 pt-3">
			<h4 class="text-xs font-semibold">{m.research_return_histogram()}</h4>
			{#if maxBin}
				<ul
					aria-label={m.research_return_histogram()}
					class="flex h-20 items-end gap-0.5 border-b border-base-300"
				>
					{#each stats.histogram as bin, i (i)}
						{@const label = `${percent(bin.min)} – ${percent(bin.max)}: ${number.format(bin.count)}`}
						<li
							class="histogram-bar min-w-0 flex-1 bg-primary"
							style:height={`${(100 * bin.count) / maxBin}%`}
							title={label}
						>
							<span class="sr-only">{label}</span>
						</li>
					{/each}
				</ul>
				<div class="bb-subtle flex justify-between gap-2 text-xs tabular-nums">
					<span>{percent(stats.histogram[0].min)}</span>
					<span>{percent(stats.histogram[stats.histogram.length - 1].max)}</span>
				</div>
			{:else}
				<p class="bb-muted">{m.research_return_no_samples()}</p>
			{/if}
		</div>

		<details class="border-t border-base-300 pt-3">
			<summary class="bb-muted cursor-pointer">{m.research_return_methodology()}</summary>
			<p class="bb-subtle mt-1 max-w-[80ch] text-xs">{m.research_return_basis()}</p>
			<p class="bb-subtle mt-1 max-w-[80ch] text-xs">
				{m.research_return_annual_basis()}
				{#if report?.annualDays}
					{m.research_annual_basis_days({
						days: report.annualDays,
						source: report.annualDaysSource ?? '-'
					})}
				{/if}
			</p>
			{#if benchmark}<p class="bb-subtle mt-1 max-w-[80ch] text-xs">
					{m.research_benchmark_excess_basis()}
				</p>{/if}
		</details>
	{/if}
</section>

<style>
	.stat-grid {
		display: grid;
		grid-template-columns: repeat(auto-fill, minmax(9.5rem, 1fr));
		gap: 0.625rem 1.25rem;
		font-variant-numeric: tabular-nums;
	}
	.stat-grid dt {
		font-size: 0.75rem;
		color: var(--bb-subtle);
	}
	.stat-grid dd {
		font-weight: 500;
	}
	.histogram-bar {
		opacity: 0.75;
		transition: opacity 150ms var(--bb-ease);
	}
	.histogram-bar:hover {
		opacity: 1;
	}
</style>
