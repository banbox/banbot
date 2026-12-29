<script lang="ts">
	import { onMount } from 'svelte';
	import * as m from '$lib/paraglide/messages.js';
	import RunIssues from './RunIssues.svelte';
	import { Notice } from '$lib/ui';
	import SeriesChart from './SeriesChart.svelte';
	import { analysisProblems } from './problems';
	import {
		count,
		duration,
		LONG_SHORT,
		labelsOf,
		list,
		navLines,
		num,
		pct,
		pvalue,
		quantileColors,
		quantileCount,
		retentionPoints,
		lagRows,
		tone,
		type Analysis,
		type HalfLifeLike,
		type ICStats
	} from './analysis';

	let { analysis }: { analysis: Analysis } = $props();

	let strategyIndex = $state(0);
	let pickedColumn = $state('');
	let pickedLabel = $state('');
	let basis = $state<'net' | 'gross'>('net');
	let dark = $state(false);

	onMount(() => {
		const sync = () => (dark = document.documentElement.getAttribute('data-theme') === 'dark');
		sync();
		const watch = new MutationObserver(sync);
		watch.observe(document.documentElement, { attributes: true, attributeFilter: ['data-theme'] });
		return () => watch.disconnect();
	});

	const strategies = $derived(list(analysis.strategies));
	const strategy = $derived(strategies[Math.min(strategyIndex, strategies.length - 1)]);
	const columns = $derived(list(strategy?.columns));
	const column = $derived(columns.find((c) => c.column === pickedColumn) ?? columns[0]);
	const labels = $derived(labelsOf(strategy, column?.column ?? ''));
	const label = $derived(labels.find((l) => l.label === pickedLabel) ?? labels[0]);
	const allLabels = $derived(
		[...new Set(columns.flatMap((c) => list(c.labels).map((l) => l.label)))].sort()
	);
	const quantiles = $derived(quantileCount(strategy));
	const curve = $derived(list(column?.decay?.lag_curves).find((c) => c.label === label?.label));
	const layers = $derived(label?.layers ?? null);
	const lines = $derived.by(() => {
		const colors = quantileColors(Math.max(layers?.quantiles ?? 0, 1), dark);
		let q = 0;
		return navLines(layers, basis).map((line) => ({
			key: line.key,
			label: line.label,
			points: line.points,
			color: line.longShort ? 'currentColor' : colors[q++],
			dashed: line.longShort,
			thick: line.longShort
		}));
	});
	const groups = $derived(list(label?.groups));
	const redundancy = $derived(strategy?.redundancy ?? null);
	const returns = $derived(list(strategy?.factor_returns));
	const noLags = $derived(columns.length > 0 && columns.every((c) => !c.decay));
	const noReturns = $derived(
		columns.length > 0 &&
			columns.every((c) => list(c.labels).every((l) => !l.sections && l.matured_sections))
	);
	const noGroups = $derived(
		columns.length > 0 && columns.every((c) => list(c.labels).every((l) => !list(l.groups).length))
	);

	// IC and rank IC share one row layout: one row per factor column, label and kind.
	const icRows = $derived(
		columns.flatMap((c) =>
			list(c.labels).flatMap((l) => [
				{
					column: c.column,
					label: l.label,
					kind: 'IC',
					sections: l.sections,
					mean: l.mean_ic,
					ir: l.ic_ir,
					stats: l.ic_stats
				},
				{
					column: c.column,
					label: l.label,
					kind: 'Rank IC',
					sections: l.sections,
					mean: l.mean_rank_ic,
					ir: l.rank_ic_ir,
					stats: l.rank_ic_stats
				}
			])
		)
	);

	function halfLife(h: HalfLifeLike | undefined): string {
		if (!h) return '-';
		if (h.decisions === null) {
			const reasons: Record<string, string> = {
				'too-few-points': m.fa_reason_too_few(),
				'no-baseline': m.fa_reason_no_baseline(),
				'no-decay': m.fa_reason_no_decay()
			};
			return h.reason ? (reasons[h.reason] ?? h.reason) : '-';
		}
		const time = h.ms === null ? '' : ` (${duration(h.ms)})`;
		return `${num(h.decisions, 1)} ${m.fa_decisions()}${time}`;
	}
	const stat = (s: ICStats | null | undefined, key: keyof ICStats) =>
		s ? (s[key] as number | null) : null;
</script>

{#snippet header(text: string, hint?: string)}
	<div class="flex flex-wrap items-baseline gap-x-3 px-4">
		<h3 class="text-sm font-semibold">{text}</h3>
		{#if hint}<span class="bb-muted text-xs">{hint}</span>{/if}
	</div>
{/snippet}

<div class="space-y-5 py-3">
	<RunIssues problems={analysisProblems(analysis)} />
	{#if noReturns}
		<Notice tone="warn">{m.fa_no_returns()}</Notice>
	{/if}

	{#if !strategy}
		<p class="bb-muted px-4 text-sm">{m.fa_no_evaluations()}</p>
	{:else}
		<div class="flex flex-wrap items-center gap-x-4 gap-y-2 px-4 text-xs">
			{#if strategies.length > 1}
				<label class="flex items-center gap-2"
					>{m.fa_strategy()}
					<select class="select select-sm" bind:value={strategyIndex}>
						{#each strategies as s, i (i)}
							<option value={i}>{s.strategy_id || m.fa_unnamed_strategy()}</option>
						{/each}
					</select>
				</label>
			{/if}
			<span class="bb-muted"
				>{m.fa_meta({
					evaluations: count(strategy.evaluations),
					decisions: count(strategy.decisions),
					quantiles: quantiles || analysis.quantiles
				})}</span
			>
		</div>

		<section class="space-y-2">
			{@render header(m.fa_ic_title(), m.fa_ic_hint())}
			<div
				class="max-w-full overflow-x-auto"
				role="region"
				aria-label={m.fa_ic_title()}
				tabindex="0"
			>
				<table class="table table-sm">
					<thead>
						<tr>
							<th>{m.u5_factor_column()}</th><th>{m.u5_factor_label()}</th><th></th>
							<th class="num">{m.fa_samples()}</th><th class="num">{m.fa_mean()}</th>
							<th class="num">IR</th><th class="num">t</th><th class="num">p</th>
							<th class="num">{m.fa_adj_p()}</th><th class="num">{m.fa_effective()}</th>
							<th class="num">{m.fa_hac_lag()}</th>
						</tr>
					</thead>
					<tbody>
						{#each icRows as row, i (i)}
							<tr>
								<td class="font-medium">{row.column}</td><td>{row.label}</td><td>{row.kind}</td>
								<td class="num">{count(stat(row.stats, 'samples') ?? row.sections)}</td>
								<td class="num {tone(row.mean)}">{num(row.mean, 4)}</td>
								<td class="num">{num(row.ir)}</td>
								<td class="num">{num(stat(row.stats, 't_stat'), 2)}</td>
								<td class="num">{pvalue(stat(row.stats, 'p_value'))}</td>
								<td class="num">{pvalue(stat(row.stats, 'adjusted_p'))}</td>
								<td class="num">{num(stat(row.stats, 'effective_samples'), 1)}</td>
								<td class="num">{row.stats?.overlap_known ? row.stats.lag : '-'}</td>
							</tr>
						{/each}
					</tbody>
				</table>
			</div>
		</section>

		<section class="space-y-2">
			{@render header(m.fa_quantile_title(), m.fa_quantile_hint())}
			<div
				class="max-w-full overflow-x-auto"
				role="region"
				aria-label={m.fa_quantile_title()}
				tabindex="0"
			>
				<table class="table table-sm">
					<thead>
						<tr>
							<th>{m.u5_factor_column()}</th><th>{m.u5_factor_label()}</th>
							{#each Array.from({ length: quantiles }, (_, q) => q) as q (q)}
								<th class="num">Q{q + 1}</th>
							{/each}
							<th class="num">{m.fa_long_short()}</th><th class="num">{m.fa_long_short()} IR</th>
						</tr>
					</thead>
					<tbody>
						{#each columns as c (c.column)}
							{#each list(c.labels) as l (l.label)}
								<tr>
									<td class="font-medium">{c.column}</td><td>{l.label}</td>
									{#each Array.from({ length: quantiles }, (_, q) => q) as q (q)}
										{@const v = list(l.quantile_means)[q] ?? null}
										<td class="num {tone(v)}">{num(v, 4)}</td>
									{/each}
									<td class="num {tone(l.mean_long_short)}">{num(l.mean_long_short, 4)}</td>
									<td class="num">{num(l.long_short_ir)}</td>
								</tr>
							{/each}
						{/each}
					</tbody>
				</table>
			</div>
		</section>

		<div
			class="flex flex-wrap items-center gap-x-4 gap-y-2 border-t border-base-300 px-4 pt-3 text-xs"
		>
			<label class="flex items-center gap-2"
				>{m.u5_factor_column()}
				<select
					class="select select-sm"
					value={column?.column}
					onchange={(e) => (pickedColumn = e.currentTarget.value)}
				>
					{#each columns as c (c.column)}<option value={c.column}>{c.column}</option>{/each}
				</select>
			</label>
			<label class="flex items-center gap-2"
				>{m.u5_factor_label()}
				<select
					class="select select-sm"
					value={label?.label}
					onchange={(e) => (pickedLabel = e.currentTarget.value)}
				>
					{#each allLabels as l (l)}<option value={l}>{l}</option>{/each}
				</select>
			</label>
			{#if column}
				<span class="bb-muted num"
					>{m.fa_coverage()}
					{pct(column.mean_coverage, 1)} · {m.fa_top_turnover()}
					{pct(column.top_quantile_turnover.mean, 1)} · {m.fa_autocorr()}
					{num(column.mean_rank_autocorrelation)}</span
				>
			{/if}
		</div>

		{#if label?.layers}
			<section class="space-y-2">
				{@render header(
					m.fa_layers_title(),
					m.fa_layers_hint({ periods: count(label.layers.periods), n: label.layers.quantiles })
				)}
				<div class="px-4">
					<div class="mb-2 join" role="group" aria-label={m.fa_basis()}>
						{#each ['net', 'gross'] as value (value)}
							<button
								class="btn btn-xs join-item"
								class:btn-active={basis === value}
								aria-pressed={basis === value}
								onclick={() => (basis = value as 'net' | 'gross')}
								>{value === 'net' ? m.fa_net() : m.fa_gross()}</button
							>
						{/each}
					</div>
					<SeriesChart {lines} baseline={1} label={m.fa_layers_title()} yText={(v) => num(v, 3)} />
				</div>
				<div
					class="max-w-full overflow-x-auto"
					role="region"
					aria-label={m.fa_layers_title()}
					tabindex="0"
				>
					<table class="table table-sm">
						<thead>
							<tr>
								<th>{m.fa_layer()}</th><th class="num">{m.fa_total_return()}</th>
								<th class="num">{m.fa_annual_return()}</th><th class="num">{m.fa_volatility()}</th>
								<th class="num">Sharpe</th><th class="num">Sortino</th>
								<th class="num">{m.fa_max_drawdown()}</th><th class="num">Calmar</th>
								<th class="num">{m.fa_win_rate()}</th><th class="num">{m.fa_turnover()}</th>
								<th class="num">{m.fa_cost()}</th>
							</tr>
						</thead>
						<tbody>
							{#each list(label.layers.layers) as layer (layer.layer)}
								<tr>
									<td class="font-medium"
										>{layer.layer === LONG_SHORT
											? m.fa_long_short()
											: layer.layer.toUpperCase()}</td
									>
									<td class="num {tone(layer.total_return)}">{pct(layer.total_return)}</td>
									<td class="num {tone(layer.annual_return)}">{pct(layer.annual_return)}</td>
									<td class="num">{pct(layer.annual_volatility)}</td>
									<td class="num">{num(layer.sharpe, 2)}</td>
									<td class="num">{num(layer.sortino, 2)}</td>
									<td class="num">{pct(layer.max_drawdown)}</td>
									<td class="num">{num(layer.calmar, 2)}</td>
									<td class="num">{pct(layer.win_rate, 1)}</td>
									<td class="num">{pct(layer.mean_turnover, 1)}</td>
									<td class="num">{pct(layer.total_cost)}</td>
								</tr>
							{/each}
						</tbody>
					</table>
				</div>
			</section>
		{/if}

		{#if column?.decay}
			{@const decay = column.decay}
			<section class="space-y-2">
				{@render header(m.fa_decay_title(), m.fa_decay_hint())}
				{#if curve}
					<div class="grid gap-4 px-4 lg:grid-cols-2">
						<SeriesChart
							lines={[
								{
									key: 'retention',
									label: m.fa_retention(),
									color: 'var(--bb-series-1)',
									points: retentionPoints(curve)
								}
							]}
							xKind="number"
							xLabel={m.fa_lag() + ' '}
							baseline={0}
							height={180}
							label={m.fa_retention()}
							yText={(v) => num(v, 2)}
						/>
						<div
							class="max-w-full overflow-x-auto"
							role="region"
							aria-label={m.fa_decay_title()}
							tabindex="0"
						>
							<table class="table table-sm">
								<thead>
									<tr>
										<th class="num">{m.fa_lag()}</th><th class="num">{m.fa_samples()}</th>
										<th class="num">IC</th><th class="num">Rank IC</th>
										<th class="num">{m.fa_retention()}</th>
									</tr>
								</thead>
								<tbody>
									{#each lagRows(curve) as row (row.lag)}
										<tr>
											<td class="num">{row.lag}</td><td class="num">{count(row.sections)}</td>
											<td class="num {tone(row.meanIC)}">{num(row.meanIC, 4)}</td>
											<td class="num {tone(row.meanRankIC)}">{num(row.meanRankIC, 4)}</td>
											<td class="num">{num(row.retention, 3)}</td>
										</tr>
									{/each}
								</tbody>
							</table>
						</div>
					</div>
				{/if}
				<dl class="bb-dl px-4 text-xs">
					{#if curve}
						<dt>{m.fa_half_life()} ({m.fa_rank_ic_retention()})</dt>
						<dd class="num">{halfLife(curve.half_life)}</dd>
					{/if}
					<dt>{m.fa_half_life()} ({m.fa_autocorr()})</dt>
					<dd class="num">{halfLife(decay.autocorrelation_half_life)}</dd>
					{#if list(decay.autocorrelation).length}
						<dt>{m.fa_autocorr()}</dt>
						<dd class="num">
							{list(decay.autocorrelation)
								.map((p) => `${p.lag}: ${num(p.mean, 3)}`)
								.join(' · ')}
						</dd>
					{/if}
				</dl>
			</section>
		{/if}

		{#if groups.length}
			<section class="space-y-2">
				{@render header(m.fa_groups_title(), m.fa_groups_hint())}
				<div
					class="max-w-full overflow-x-auto"
					role="region"
					aria-label={m.fa_groups_title()}
					tabindex="0"
				>
					<table class="table table-sm">
						<thead>
							<tr>
								<th>{m.fa_group()}</th><th class="num">{m.fa_share()}</th>
								<th class="num">{m.fa_mean_pairs()}</th><th class="num">{m.fa_samples()}</th>
								<th class="num">IC</th><th class="num">Rank IC</th><th class="num">Rank IC IR</th>
								<th class="num">{m.fa_mean_return()}</th><th class="num">{m.fa_factor_rank()}</th>
								<th class="num">{m.fa_contribution()}</th><th class="num">{m.fa_long_short()}</th>
							</tr>
						</thead>
						<tbody>
							{#each groups as g, i (i)}
								<tr>
									<td class="font-medium">{g.unlabeled ? m.fa_unlabeled() : g.group}</td>
									<td class="num">{pct(g.share_of_pairs, 1)}</td>
									<td class="num">{num(g.mean_pairs, 1)}</td><td class="num">{count(g.sections)}</td
									>
									<td class="num {tone(g.mean_ic)}">{num(g.mean_ic, 4)}</td>
									<td class="num {tone(g.mean_rank_ic)}">{num(g.mean_rank_ic, 4)}</td>
									<td class="num">{num(g.rank_ic_ir)}</td>
									<td class="num {tone(g.mean_return)}">{num(g.mean_return, 4)}</td>
									<td class="num">{num(g.mean_factor_rank, 2)}</td>
									<td class="num {tone(g.mean_contribution)}">{num(g.mean_contribution, 4)}</td>
									<td class="num {tone(g.mean_long_short)}">{num(g.mean_long_short, 4)}</td>
								</tr>
							{/each}
						</tbody>
					</table>
				</div>
			</section>
		{/if}

		{#if redundancy}
			<section class="space-y-2 border-t border-base-300 pt-3">
				{@render header(
					m.fa_redundancy_title(),
					m.fa_threshold({ value: num(redundancy.threshold, 2) })
				)}
				{#if list(redundancy.clusters).length}
					<div
						class="max-w-full overflow-x-auto"
						role="region"
						aria-label={m.fa_redundancy_title()}
						tabindex="0"
					>
						<table class="table table-sm">
							<thead>
								<tr>
									<th>{m.fa_representative()}</th><th>{m.fa_members()}</th>
									<th class="num">{m.fa_max_corr()}</th><th class="num">{m.fa_mean_corr()}</th>
									<th>{m.fa_dropped()}</th>
								</tr>
							</thead>
							<tbody>
								{#each list(redundancy.clusters) as cluster, i (i)}
									<tr>
										<td class="font-medium"
											>{cluster.representative}
											<span class="bb-muted">({cluster.representative_label})</span></td
										>
										<td>{list(cluster.columns).join(', ')}</td>
										<td class="num">{num(cluster.max_abs_corr, 3)}</td>
										<td class="num">{num(cluster.mean_abs_corr, 3)}</td>
										<td
											>{list(cluster.dropped)
												.map(
													(d) =>
														`${d.column} (${num(d.correlation, 2)}${d.inverted ? ', ' + m.fa_inverted() : ''})`
												)
												.join(', ') || '-'}</td
										>
									</tr>
								{/each}
							</tbody>
						</table>
					</div>
				{/if}
				<p class="px-4 text-xs">
					<span class="bb-muted">{m.fa_independent()}</span>
					{list(redundancy.independent).join(', ') || '-'}
				</p>
			</section>
		{/if}

		{#if returns.length}
			<section class="space-y-2 border-t border-base-300 pt-3">
				{@render header(m.fa_returns_title(), m.fa_returns_hint())}
				{#each returns as r (r.label)}
					<div class="space-y-1">
						<p class="bb-muted px-4 text-xs num">
							{r.label} · {m.fa_samples()}
							{count(r.sections)} · R² {num(r.mean_r2, 3)} · {m.fa_adj_r2()}
							{num(r.mean_adj_r2, 3)} · {m.fa_instruments()}
							{num(r.mean_instruments, 1)} · {m.fa_hac_lag()}
							{r.hac_lag}
						</p>
						<div class="max-w-full overflow-x-auto" role="region" aria-label={r.label} tabindex="0">
							<table class="table table-sm">
								<thead>
									<tr>
										<th>{m.u5_factor_column()}</th><th class="num">{m.fa_samples()}</th>
										<th class="num">{m.fa_mean_return()}</th><th class="num">t</th><th class="num"
											>p</th
										>
										<th class="num">IR</th><th class="num">{m.fa_positive_share()}</th>
									</tr>
								</thead>
								<tbody>
									{#each list(r.factors) as f (f.factor)}
										<tr>
											<td class="font-medium">{f.factor}</td><td class="num">{count(f.sections)}</td
											>
											<td class="num {tone(f.mean)}">{num(f.mean, 5)}</td>
											<td class="num">{num(f.t_stat, 2)}</td><td class="num">{pvalue(f.p_value)}</td
											>
											<td class="num">{num(f.ir)}</td><td class="num">{pct(f.positive_share, 1)}</td
											>
										</tr>
									{/each}
								</tbody>
							</table>
						</div>
					</div>
				{/each}
			</section>
		{/if}

		{#if noLags || noGroups}
			<p class="bb-muted border-t border-base-300 px-4 pt-3 text-xs">
				{m.fa_not_shown()}
				{#if noLags}{m.fa_hint_lags()}{/if}
				{#if noGroups}{m.fa_hint_group()}{/if}
			</p>
		{/if}
	{/if}
</div>
