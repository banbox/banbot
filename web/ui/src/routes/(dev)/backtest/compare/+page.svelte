<script lang="ts">
	import FramePanel from '$lib/backtest/FramePanel.svelte';
	import { getContext, onMount } from 'svelte';
	import { agentContext, type SetAgentContext } from '$lib/agent/api';
	import { pageSelection } from '$lib/agent/context';
	import { page } from '$app/state';
	import { displayTimezone } from '$lib/stores/timezone';
	import { fmtDateStr } from '$lib/dateutil';
	import { localizeHref } from '$lib/paraglide/runtime';
	import * as m from '$lib/paraglide/messages.js';
	import {
		backtestBatch,
		cancelled,
		compareBacktestResults,
		compareLimit,
		compareMetrics,
		type ComparisonTask,
		type DeterminismResult
	} from '$lib/backtest/api';
	import { canCompareResults, comparisonIDs } from '$lib/backtest/comparison';
	import { getApi, withData } from '$lib/netio';
	import ResearchChart from '$lib/results/ResearchChart.svelte';
	import BenchmarkControl from '$lib/results/BenchmarkControl.svelte';
	import ReportDownload from '$lib/results/ReportDownload.svelte';
	import ReturnAnalytics from '$lib/results/ReturnAnalytics.svelte';
	import {
		equityPoints,
		inputMatch,
		returnPoints,
		type Benchmark,
		type Curve,
		type Line,
		type TimeWindow
	} from '$lib/results/research';
	import type { ExportRow } from '$lib/results/report-download';
	import { annualReturnView, benchmarkExcess, savedReturnStats } from '$lib/results/return-stats';
	import Icon from '$lib/Icon.svelte';
	import { PageHeader, Panel, EmptyState, Notice, Tip } from '$lib/ui';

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
	// 各回测的收益率曲线叠加；选了基准后再叠一条买入持有
	const chartLines = $derived.by((): Line[] => {
		const lines: Line[] = tasks
			.map((task) => ({
				label: taskLabel(task),
				points: returnPoints(equityPoints(curves[task.id]?.data))
			}))
			.filter((line) => line.points.length >= 2);
		if (benchmark)
			lines.push({
				label: `${m.research_benchmark()} · ${benchmark.symbol}`,
				points: benchmark.points
			});
		return lines;
	});
	function taskLabel(task: ComparisonTask) {
		const strats = task.inputs.strategies;
		const name = (Array.isArray(strats) ? strats.join(',') : String(strats ?? '')).trim();
		const short = name.length > 24 ? `${name.slice(0, 24)}…` : name;
		return short ? `#${task.id} ${short}` : `#${task.id}`;
	}
	let showAllInputs = $state(false);
	const curvesLoading = $derived(tasks.some((task) => task.status === 3 && !curves[task.id]));
	const assetIDs = $derived(tasks.filter((task) => task.hasAssets).map((task) => task.id));
	const inputFields = [
		['strategies', m.strategy],
		['strategyVersion', m.bt_strategy_version],
		['timeWindow', m.time_range],
		['binaryVersion', m.research_binary_version],
		['configFingerprint', m.research_config_hash],
		['inputFingerprint', m.research_input_hash],
		['dataSource', m.bt_data_source],
		['fees', m.bt_costs],
		['periods', m.time_period],
		['pairs', m.symbol],
		['parameters', m.bt_parameters],
		['separate', m.bt_separate_policies]
	] as const;
	const visibleInputFields = $derived(
		showAllInputs ? inputFields : inputFields.filter(([key]) => differences.includes(key))
	);
	const metricFields = [
		{ key: 'profitRate', label: m.profit_rate, unit: '%', direction: 1 },
		{ key: 'maxDrawdown', label: m.max_drawdown, unit: '%', direction: -1 },
		{ key: 'steadyScore', label: m.steady_score, unit: '', direction: 1 },
		{ key: 'sharpe', label: m.sharpe_ratio, unit: '', direction: 1 },
		{ key: 'sortinoRatio', label: m.sortino_ratio, unit: '', direction: 1 },
		{ key: 'winRate', label: m.win_rate, unit: '%', direction: 1 },
		{ key: 'orderNum', label: m.order_num, unit: '', direction: 0 },
		{ key: 'totFee', label: m.tot_fee, unit: '', direction: 0 }
	];
	const metrics = $derived(
		metricFields.map((metric) => {
			const values = tasks
				.map((task) => task.metrics[metric.key] ?? null)
				.filter((value): value is number => value !== null);
			// 有方向的指标标出最优值；全部相同或只有一个值时不标
			const best =
				metric.direction && values.length >= 2 && new Set(values).size > 1
					? metric.direction > 0
						? Math.max(...values)
						: Math.min(...values)
					: null;
			return {
				...metric,
				cells: tasks.map((task, index) => {
					const value = task.metrics[metric.key] ?? null;
					const baseline = tasks[0].metrics[metric.key];
					return {
						taskID: task.id,
						value,
						best: best !== null && value === best,
						delta: index === 0 || value === null || baseline == null ? null : value - baseline
					};
				})
			};
		})
	);
	const metricExport = $derived(
		metrics.flatMap((metric) =>
			metric.cells.map((cell) => ({
				metric: metric.key,
				unit: metric.unit,
				task_id: cell.taskID,
				value: cell.value,
				baseline_task_id: tasks[0].id,
				delta_from_baseline: cell.delta
			}))
		)
	);

	// Report the compared task IDs (or the batch) so the assistant can reason about them.
	const setAgentContext = getContext<SetAgentContext | undefined>(agentContext);
	$effect(() => {
		const ids = page.url.searchParams.get('ids') ?? '';
		const batch = page.url.searchParams.get('batch') ?? '';
		setAgentContext?.({ selection: pageSelection('compare_batch', ids || batch) });
		return () => setAgentContext?.({});
	});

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
		await Promise.all(
			tasks.filter((task) => task.status === 3).map((task) => loadCurve(task.id, request))
		);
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
		const response = await withData(getApi('/dev/bt_research_curve', { task_id: id }), (rsp) =>
			rsp.plots ? rsp : null
		);
		if (request !== curveRequest) return;
		curves[id] =
			response.code === 200
				? { data: response.data }
				: { data: null, error: response.msg || m.bt_request_failed() };
	}

	function timeWindow(task: ComparisonTask): TimeWindow | null {
		const value = task.inputs.timeWindow;
		return Array.isArray(value) &&
			value.length === 2 &&
			value.every((time) => typeof time === 'number' && Number.isFinite(time)) &&
			value[0] < value[1]
			? [value[0], value[1]]
			: null;
	}

	async function loadReturnExport(): Promise<ExportRow[]> {
		const rows: ExportRow[] = [];
		for (const task of tasks) {
			const report = curves[task.id]?.data;
			const equity = report?.dailyEquity;
			const stats = savedReturnStats(report?.dailyReturns, report?.annualDays);
			if (stats.status !== 'ready' || !equity) continue;
			const task_id = task.id;
			const annual = annualReturnView(report);
			const summary = {
				total_return_pct: stats.total,
				annual_return_pct: annual.status === 'ready' ? annual.pct : null,
				annual_return_days: annual.status === 'old' ? null : annual.days,
				daily_return_count: stats.count,
				mean_daily_return_pct: stats.mean,
				daily_volatility_pct: stats.volatility,
				positive_days_pct: stats.positive
			};
			for (const [metric, value] of Object.entries(summary)) rows.push({ task_id, metric, value });
			for (const { month, value } of stats.monthly)
				rows.push({ task_id, metric: 'monthly_return_pct', month_utc: month, value });
			for (const [time, value] of stats.rolling) {
				rows.push({
					task_id,
					metric: 'rolling_30_day_sharpe',
					end_utc: new Date(time).toISOString(),
					value
				});
			}
			for (const { min, max, count } of stats.histogram) {
				rows.push({
					task_id,
					metric: 'daily_return_histogram_count',
					min_pct: min,
					max_pct: max,
					value: count
				});
			}
			const excess =
				benchmark &&
				benchmarkExcess(equity, benchmark.points, report?.annualDays, timeWindow(task));
			if (benchmark && excess) {
				const identity = {
					task_id,
					venue: benchmark.venue,
					market: benchmark.market,
					symbol: benchmark.symbol,
					start_utc: new Date(excess.start).toISOString(),
					end_utc: new Date(excess.end).toISOString()
				};
				const metrics = {
					strategy_return_pct: excess.strategyReturn,
					buy_hold_return_pct: excess.benchmarkReturn,
					excess_return_pp: excess.excess,
					aligned_daily_return_count: excess.activeCount,
					annualized_tracking_error_pct: excess.trackingError,
					annualized_information_ratio: excess.informationRatio
				};
				for (const [metric, value] of Object.entries(metrics))
					rows.push({ ...identity, metric, value });
			}
		}
		return rows;
	}

	function showInput(key: string, value: unknown, timezone: string) {
		if (value === null || value === undefined || value === '') return '-';
		if (key === 'timeWindow' && Array.isArray(value)) {
			return value.map((ms) => fmtDateStr(ms, 'YYYY-MM-DD HH:mm:ss', timezone)).join(' – ');
		}
		if (typeof value === 'boolean') return value ? m.yes() : m.no();
		return typeof value === 'object' ? JSON.stringify(value, null, 2) : String(value);
	}

	function showStatus(status: number) {
		switch (status) {
			case 1:
				return m.pending();
			case 2:
				return m.running();
			case 3:
				return m.bt_completed();
			case 4:
				return m.bt_failed();
			case cancelled:
				return m.bt_cancelled();
			default:
				return '-';
		}
	}

	function statusTone(status: number) {
		return status === 3
			? 'badge-success'
			: status === 4
				? 'badge-error'
				: status === 2
					? 'badge-info'
					: 'badge-ghost';
	}

	const monoInputs = [
		'configFingerprint',
		'inputFingerprint',
		'strategyVersion',
		'parameters',
		'fees'
	];

	function showNumber(value: number) {
		return new Intl.NumberFormat(undefined, { maximumFractionDigits: 4 }).format(value);
	}
</script>

<svelte:head><title>{m.bt_compare()} · Banbot</title></svelte:head>

<div class="bb-page">
	<PageHeader
		title={m.bt_compare()}
		backHref={localizeHref('/backtest')}
		backLabel={m.backtest_history()}
	>
		{#snippet meta()}
			{#if tasks.length}
				<span class="bb-muted text-[0.8125rem] tabular-nums"
					>{tasks.map((task) => `#${task.id}`).join(' · ')}</span
				>
			{/if}
		{/snippet}
		{#snippet actions()}
			{#if canCompareResults(tasks) && !loading && !error}
				{#if comparedResults}
					<span role="status" class="inline-flex items-center gap-2">
						<span
							class="badge badge-sm badge-soft {comparedResults.equal
								? 'badge-success'
								: 'badge-warning'}"
						>
							{comparedResults.equal ? m.bt_results_equal() : m.bt_results_differ()}
						</span>
						<span class="bb-subtle text-xs">v{comparedResults.version}</span>
					</span>
				{/if}
				{#if resultsError}<span class="text-xs text-error" role="alert">{resultsError}</span>{/if}
				<button
					type="button"
					class="btn btn-sm"
					title={m.bt_consistency()}
					disabled={checkingResults}
					onclick={checkResults}
				>
					{#if checkingResults}<span
							class="loading loading-spinner loading-xs"
							role="status"
							aria-label={m.loading()}
						></span>{/if}
					{m.bt_check_results()}
				</button>
			{/if}
		{/snippet}
	</PageHeader>

	{#if batchIDs.length > compareLimit}
		<Panel title={m.bt_compare_pick()} count={`${selected.length} / ${compareLimit}`}>
			{#snippet actions()}
				<button
					class="btn btn-sm"
					disabled={loading || selected.length < 2}
					onclick={() => loadMetrics(selected.join(','))}
				>
					<Icon name="compare" class="size-4" />{m.bt_compare()}
				</button>
			{/snippet}
			<fieldset
				class="flex max-h-40 flex-wrap items-center gap-x-4 gap-y-2 overflow-auto text-[0.8125rem]"
			>
				<legend class="bb-muted mb-2 text-xs">{m.bt_compare_limit()}</legend>
				{#each batchIDs as id (id)}
					<label class="flex cursor-pointer items-center gap-1.5 tabular-nums">
						<input
							class="checkbox checkbox-xs"
							type="checkbox"
							value={id}
							bind:group={selected}
							disabled={loading || (selected.length >= compareLimit && !selected.includes(id))}
						/>
						#{id}
					</label>
				{/each}
			</fieldset>
		</Panel>
	{/if}

	{#if loading}
		<div class="bb-panel flex flex-col gap-3 p-4" role="status" aria-label={m.loading()}>
			<div class="skeleton h-4 w-48"></div>
			<div class="skeleton h-40 w-full"></div>
			<div class="skeleton h-4 w-2/3"></div>
			<div class="skeleton h-4 w-1/2"></div>
		</div>
	{/if}
	{#if error}
		<div class="bb-panel">
			<EmptyState tone="error" icon="alert" title={m.bt_compare_failed()} description={error}>
				<a class="btn btn-sm" href={localizeHref('/backtest')}>{m.backtest_history()}</a>
			</EmptyState>
		</div>
	{:else if !loading && !tasks.length}
		<div class="bb-panel">
			<EmptyState
				icon="compare"
				title={m.bt_compare_empty()}
				description={m.bt_compare_empty_desc()}
			>
				<a class="btn btn-sm" href={localizeHref('/backtest')}>{m.backtest_history()}</a>
			</EmptyState>
		</div>
	{/if}

	{#if tasks.length}
		{@const benchmarkBounds = timeWindow(tasks[0])}
		{@const idle = tasks.filter((task) => task.status === 3 && task.metrics.orderNum === 0)}
		{#if idle.length}
			<Notice tone="warn" compact>
				{m.ux19_compare_no_orders({ ids: idle.map((task) => `#${task.id}`).join(', ') })}
			</Notice>
		{/if}
		<section class="bb-panel" aria-labelledby="backtest-returns">
			<div class="bb-panel-head">
				<h2 id="backtest-returns" class="bb-panel-title">{m.research_return()}</h2>
				{#if tasks.some((task) => curves[task.id]?.data?.dailyEquity?.length)}
					<ReportDownload
						filename={`backtest-compare-${tasks.map((task) => task.id).join('-')}-returns`}
						label={m.research_export_returns()}
						load={loadReturnExport}
					/>
				{/if}
			</div>
			<div class="bb-panel-body flex min-w-0 flex-col gap-3">
				{#if benchmarkBounds && chartLines.length}
					<ResearchChart
						label={m.research_return()}
						lines={chartLines}
						bounds={benchmarkBounds}
						height={320}
						format="percent"
					/>
				{:else if curvesLoading}
					<div class="skeleton h-[320px] w-full" role="status" aria-label={m.loading()}></div>
				{:else}
					<p class="bb-muted text-[0.8125rem]" role="status">{m.research_curve_missing()}</p>
				{/if}
				{#if tasks[0].status === 3 && benchmarkBounds}
					<div class="border-t border-base-300 pt-3">
						{#key curveRequest}
							{@const request = curveRequest}
							<BenchmarkControl
								taskID={tasks[0].id}
								update={(value) => {
									if (request === curveRequest) benchmark = value;
								}}
							/>
						{/key}
					</div>
				{/if}
			</div>
		</section>

		<section class="bb-panel" aria-labelledby="backtest-metrics">
			<div class="bb-panel-head">
				<h2 id="backtest-metrics" class="bb-panel-title">{m.bt_metrics()}</h2>
				<ReportDownload
					filename={`backtest-compare-${tasks.map((task) => task.id).join('-')}-metrics`}
					rows={metricExport}
				/>
			</div>
			<div class="bb-panel-flush">
				<table class="table table-sm">
					<thead
						><tr
							><th scope="col" class="w-40">{m.bt_metrics()}</th
							>{#each tasks as task, index (task.id)}
								<th scope="col" class="num min-w-32">
									<a class="link link-primary" href={localizeHref(`/backtest/item?id=${task.id}`)}
										>#{task.id}</a
									>{#if index === 0}<span class="ml-1.5 font-normal">{m.bt_baseline()}</span>{/if}
									<div
										class="bb-muted max-w-48 truncate text-xs font-normal"
										title={taskLabel(task)}
									>
										{taskLabel(task).replace(`#${task.id}`, '').trim()}
									</div>
								</th>
							{/each}</tr
						></thead
					>
					<tbody
						>{#each metrics as metric (metric.key)}
							<tr
								><th scope="row" class="bb-muted font-normal">{metric.label()}</th
								>{#each metric.cells as { taskID, value, delta, best } (taskID)}
									<td class="num" class:font-semibold={best} class:text-success={best}>
										{value == null ? '-' : `${showNumber(value)}${metric.unit}`}{#if best}<span
												class="sr-only"
											>
												({m.bt_best()})</span
											>{/if}
										{#if delta !== null}
											<span
												class="delta"
												class:up={delta * metric.direction > 0}
												class:down={delta * metric.direction < 0}
											>
												{delta > 0 ? '+' : ''}{showNumber(delta)}{metric.unit === '%' ? ' pp' : ''}
											</span>
										{/if}
									</td>
								{/each}</tr
							>
						{/each}</tbody
					>
				</table>
			</div>
			{#if canCompareResults(tasks) && !loading && !error && comparedResults?.difference}
				<div class="flex flex-col gap-2 border-t border-base-300 px-4 py-2.5 text-[0.8125rem]">
					{#if comparedResults?.difference}
						<code class="break-all text-xs">{comparedResults.difference.path}</code>
						<dl class="bb-dl">
							{#each [comparedResults.difference.left, comparedResults.difference.right] as value, i (i)}
								<dt>#{tasks[i].id}</dt>
								<dd class="font-mono text-xs">
									{value ? value.json + (value.truncated ? '…' : '') : m.bt_result_missing()}
								</dd>
							{/each}
						</dl>
					{/if}
				</div>
			{/if}
		</section>

		{#if tasks.some((task) => task.no_data)}
			<p class="text-warning text-[0.8125rem]" role="status">{m.ux20_compare_no_data()}</p>
		{/if}
		<section class="bb-panel" aria-labelledby="backtest-inputs">
			<div class="bb-panel-head">
				<h2 id="backtest-inputs" class="bb-panel-title">
					{m.bt_input_differences()}{#if differences.length}<span
							class="bb-subtle ml-2 font-normal tabular-nums">{differences.length}</span
						>{:else}<span class="badge badge-sm badge-soft badge-success ml-2"
							>{m.bt_inputs_identical()}</span
						>{/if}<Tip text={m.research_input_scope()} />
				</h2>
				<label class="flex cursor-pointer items-center gap-1.5 text-xs">
					<input type="checkbox" class="checkbox checkbox-xs" bind:checked={showAllInputs} />
					{m.bt_show_all_fields({ count: inputFields.length })}
				</label>
			</div>
			<div class="bb-panel-flush">
				<table class="table table-sm">
					<thead
						><tr
							><th scope="col" class="w-40">{m.configuration()}</th>{#each tasks as task (task.id)}
								<th scope="col" class="min-w-40"
									><a class="link link-primary" href={localizeHref(`/backtest/item?id=${task.id}`)}
										>#{task.id}</a
									></th
								>
							{/each}</tr
						></thead
					>
					<tbody>
						<tr
							><th scope="row" class="bb-muted font-normal">{m.status()}</th
							>{#each tasks as task (task.id)}
								<td
									><span class="badge badge-sm badge-soft {statusTone(task.status)}"
										>{showStatus(task.status)}</span
									></td
								>
							{/each}</tr
						>
						{#each visibleInputFields as [key, label] (key)}
							{@const differs = differences.includes(key)}
							<tr class:differs>
								<th scope="row" class="font-normal" class:bb-muted={!differs}>
									<span class="inline-flex items-center gap-1.5"
										>{label()}{#if differs}<span class="badge badge-xs badge-soft badge-warning"
												>{m.bt_different()}</span
											>{/if}</span
									>
								</th>
								{#each tasks as task (task.id)}
									{@const match = inputMatch(
										tasks[0].inputs.inputFingerprint,
										task.inputs.inputFingerprint
									)}
									<td class="align-top"
										><div
											class="max-h-40 overflow-auto whitespace-pre-wrap {key.endsWith('Fingerprint')
												? 'break-all'
												: 'break-words'} {monoInputs.includes(key) ? 'font-mono text-xs' : ''}"
										>
											{showInput(key, task.inputs[key], $displayTimezone)}
										</div>
										{#if key === 'inputFingerprint' && task.id !== tasks[0].id && match !== null}
											<span class="text-xs {match ? 'text-success' : 'text-warning'}"
												>{match ? m.research_input_same() : m.research_input_different()}</span
											>
										{/if}
									</td>
								{/each}
							</tr>
						{/each}
					</tbody>
				</table>
			</div>
			{#if tasks.some((task) => task.inputs.inputFingerprint == null)}
				<div class="border-t border-base-300 p-2">
					<Notice tone="warn" compact>{m.research_missing_snapshot()}</Notice>
				</div>
			{/if}
		</section>

		<Panel title={m.research_return_stats()} flush>
			<div class="overflow-hidden">
				<div class="analytics-grid">
					{#each tasks as task (task.id)}
						<div class="min-w-0 p-4">
							<ReturnAnalytics
								title={`#${task.id}`}
								report={curves[task.id]?.data}
								{benchmark}
								bounds={timeWindow(task)}
								loading={task.status === 3 && !curves[task.id]}
								error={curves[task.id]?.error}
							/>
						</div>
					{/each}
				</div>
			</div>
		</Panel>

		<section class="bb-panel" aria-labelledby="backtest-assets">
			<div class="bb-panel-head">
				<h2 id="backtest-assets" class="bb-panel-title">{m.compare_assets()}</h2>
			</div>
			{#if assetIDs.length >= 2}
				<FramePanel
					title={m.compare_assets()}
					class="overflow-hidden rounded-b-md"
					path={`/dev/compare_assets?ids=${assetIDs.join(',')}&timezone=${encodeURIComponent($displayTimezone)}`}
				/>
			{:else}
				<p class="bb-muted px-4 py-6 text-center text-[0.8125rem]">{m.bt_assets_unavailable()}</p>
			{/if}
		</section>
	{/if}
</div>

<style>
	.delta {
		display: block;
		font-size: 0.75rem;
		font-weight: 400;
		color: var(--bb-subtle);
	}
	.delta:global(.up) {
		color: var(--bb-up);
	}
	.delta:global(.down) {
		color: var(--bb-down);
	}
	tr.differs > :is(th, td) {
		background: color-mix(in oklab, var(--color-warning) 9%, transparent);
	}
	.analytics-grid {
		display: grid;
		grid-template-columns: repeat(auto-fit, minmax(min(100%, 22rem), 1fr));
		margin: 0 -1px -1px 0;
	}
	.analytics-grid > div {
		border-right: 1px solid var(--color-base-300);
		border-bottom: 1px solid var(--color-base-300);
	}
</style>
