<script lang="ts">
	import { page } from '$app/state';
	import * as m from '$lib/paraglide/messages.js';
	import type { UnifiedBacktestReport } from '$lib/dev/types';
	import {
		numericText,
		quantileCount,
		reportIdentity,
		reportStatus,
		reportBookAvailable
	} from './report';
	import FactorTimeline from './FactorTimeline.svelte';
	import RunIssues from '$lib/factor/RunIssues.svelte';
	import { reportProblems } from '$lib/factor/problems';
	import { StatusBadge, Disclosure } from '$lib/ui';
	import { fmtNum } from '$lib/format';

	let { report }: { report: UnifiedBacktestReport } = $props();
	const identity = $derived(reportIdentity(report));
	const status = $derived(reportStatus(report));
	const taskID = $derived(page.url.searchParams.get('id'));
</script>

<div class="flex min-w-0 flex-col gap-4">
	<section class="bb-panel">
		<div class="bb-panel-head">
			<h2 class="bb-panel-title">{m.overview()}</h2>
			<div class="bb-toolbar">
				<StatusBadge status={status === 'complete' ? 'done' : 'warn'} size="sm" />
				<span class="badge badge-sm badge-ghost">v{report.Version}</span>
			</div>
		</div>
		<div class="bb-panel-body flex flex-col gap-3">
			<dl class="grid gap-x-6 gap-y-2 text-[0.8125rem] sm:grid-cols-3">
				{#each [[m.result_engine(), identity.engines], [m.result_execution_mode(), identity.modes], [m.result_account_id(), identity.accounts]] as [label, value] (label)}
					<div class="min-w-0">
						<dt class="bb-subtle text-xs">{label}</dt>
						<dd class="break-words">{value}</dd>
					</div>
				{/each}
			</dl>
			{#if report.Errors?.length}
				<div
					role="alert"
					class="rounded border border-error/40 bg-error/10 px-3 py-2 text-[0.8125rem]"
				>
					<pre class="font-sans whitespace-pre-wrap break-words text-error">{report.Errors.join(
							'\n'
						)}</pre>
				</div>
			{/if}
			{#if !report.Results?.length}<p class="bb-muted text-[0.8125rem]">
					{m.result_no_results()}
				</p>{/if}
		</div>
	</section>

	{#each report.Results || [] as result, resultIndex (resultIndex)}
		<section class="bb-panel">
			<div class="bb-panel-head">
				<h3 class="bb-panel-title break-all">
					<span class="bb-subtle font-normal">{m.result_strategy_id()}</span>
					{result.StrategyID || '-'}
				</h3>
				<div class="bb-toolbar">
					<span class="badge badge-sm badge-ghost">{result.Engine}</span>
					<span class="badge badge-sm badge-ghost">{result.Manifest.ExecutionMode || '-'}</span>
				</div>
			</div>
			<div class="bb-panel-body flex flex-col gap-4 text-[0.8125rem]">
				<p>
					<span class="bb-subtle">{m.result_account_id()}</span>
					<span class="break-all">{result.AccountID || '-'}</span>
				</p>
				{#if result.Engine === 'factor'}
					<dl class="grid grid-cols-2 gap-x-6 gap-y-3 sm:grid-cols-4">
						{#each [[m.result_decisions(), result.Decisions], [m.result_executions(), result.Executions], [m.result_skipped(), result.Skipped], [m.result_incomplete(), result.Incomplete], [m.result_unresolved(), result.Unresolved], [m.result_targets_accepted(), result.TargetsAccepted], [m.result_fills(), result.Fills], [m.result_account_fills(), result.AccountFills]] as [label, value] (label)}
							<div class="min-w-0">
								<dt class="bb-subtle text-xs">{label}</dt>
								<dd class="text-sm font-semibold tabular-nums">
									{value}
								</dd>
							</div>
						{/each}
					</dl>
					<RunIssues problems={reportProblems(result)} />
				{/if}
				{#if result.Unresolved > 0}<div
						role="alert"
						class="rounded border border-warning/40 bg-warning/10 px-3 py-2 text-warning"
					>
						{m.result_unresolved()}: {result.Unresolved}
					</div>{/if}

				<div class="flex flex-col gap-2 border-t border-base-300 pt-3">
					<h4 class="text-sm font-semibold">
						{m.result_book()}
						<span class="bb-subtle font-normal">· {result.Manifest.Currency || '-'}</span>
					</h4>
					{#if result.Engine === 'factor' && reportBookAvailable(report)}
						<dl class="grid grid-cols-2 gap-x-6 gap-y-3 sm:grid-cols-3 lg:grid-cols-6">
							{#each [[m.result_nav(), result.Book.NAV], [m.result_cash(), result.Book.Cash], [m.tot_fee(), result.Book.Fees], [m.result_slippage(), result.Book.Slippage], [m.result_funding(), result.Book.Funding], [m.result_turnover(), result.Book.Turnover]] as [label, value] (label)}
								<div class="min-w-0">
									<dt class="bb-subtle text-xs">{label}</dt>
									<dd class="tabular-nums break-all">
										{fmtNum(value, { digits: 8 })}
									</dd>
								</div>
							{/each}
						</dl>
						<details>
							<summary class="cursor-pointer">{m.result_quantities()}</summary>
							<div class="mt-2 max-h-72 overflow-auto rounded border border-base-300">
								<table class="table table-xs table-pin-rows">
									<thead><tr><th>SID</th><th class="num">{m.result_quantities()}</th></tr></thead>
									<tbody
										>{#each Object.entries(result.Book.Quantities || {}) as [sid, quantity] (sid)}<tr
												><td>{sid}</td><td class="num">{quantity}</td></tr
											>{/each}</tbody
									>
								</table>
							</div>
						</details>
					{:else if result.Engine === 'factor'}<p class="bb-muted">
							{m.result_book_unavailable()}
						</p>
					{:else}<p class="bb-muted">-</p>{/if}
				</div>

				<div class="flex flex-col gap-2 border-t border-base-300 pt-3">
					<h4 class="text-sm font-semibold">{m.result_summary()}</h4>
					{#if Object.keys(result.Summary || {}).length}
						<div class="overflow-x-auto rounded border border-base-300">
							<table class="table table-sm">
								<thead
									><tr
										><th>{m.result_column()}</th><th>{m.result_label()}</th><th class="num"
											>{m.result_sections()}</th
										><th class="num">IC</th><th class="num">RankIC</th><th class="num">ICIR</th><th
											class="num">RankICIR</th
										><th class="num">Q1 – Q{quantileCount(result)}</th></tr
									></thead
								>
								<tbody
									>{#each Object.entries(result.Summary || {}) as [column, labels] (column)}
										{#each Object.entries(labels) as [label, summary] (label)}
											<tr
												><td>{column}</td><td>{label}</td><td class="num">{summary.Sections}</td>
												<td class="num">{summary.Sections ? summary.MeanIC.toFixed(4) : '-'}</td><td
													class="num">{summary.Sections ? summary.MeanRankIC.toFixed(4) : '-'}</td
												>
												<td class="num">{numericText(summary.ICIR)}</td><td class="num"
													>{numericText(summary.RankICIR)}</td
												>
												<td class="num"
													>{summary.QuintileMean.map((value) => numericText(value)).join(' / ')}</td
												></tr
											>
										{/each}
									{/each}</tbody
								>
							</table>
						</div>
					{:else}<p class="bb-muted">{m.result_no_summary()}</p>{/if}
				</div>

				{#if result.Engine === 'factor' && taskID}
					<FactorTimeline {taskID} {resultIndex} />
				{/if}
				<div class="flex flex-col gap-2 border-t border-base-300 pt-3">
					<h4 class="text-sm font-semibold">{m.result_manifest()}</h4>
					<Disclosure title={m.result_manifest()} variant="plain">
						<dl class="bb-dl">
							{#each [['ManifestID', result.ManifestID], ['StrategyHash', result.StrategyHash], ['CodeRevision', result.Manifest.CodeRevision], ['FactorPlanHash', result.Manifest.FactorPlanHash], ['UniverseVersion', result.Manifest.UniverseVersion], ['VisibilityPolicy', result.Manifest.VisibilityPolicy], ['StaticUniverse', String(result.Manifest.StaticUniverse)], ['LatencyAssumption', result.Manifest.LatencyAssumption]] as [label, value] (label)}
								<dt>{label}</dt>
								<dd class={/Hash|ID|Revision/.test(label) ? 'font-mono text-xs' : ''}>
									{value || '-'}
								</dd>
							{/each}
						</dl>
					</Disclosure>
					<details>
						<summary class="cursor-pointer">{m.result_manifest()} · JSON</summary>
						<pre
							class="mt-2 max-h-96 overflow-auto rounded bg-base-200 p-3 text-xs">{JSON.stringify(
								result.Manifest,
								null,
								2
							)}</pre>
					</details>
				</div>
			</div>
		</section>
	{/each}

	<details class="bb-panel px-4 py-3 text-[0.8125rem]">
		<summary class="cursor-pointer font-medium">{m.result_raw_json()}</summary>
		<pre class="mt-3 max-h-[60vh] overflow-auto rounded bg-base-200 p-3 text-xs">{JSON.stringify(
				report,
				null,
				2
			)}</pre>
	</details>
</div>
