<script lang="ts">
	import * as m from '$lib/paraglide/messages.js';
	import { CopyButton, EmptyState, Trunc } from '$lib/ui';
	import { researchArtifact, researchStatus } from './api';
	import {
		artifactKinds,
		artifactTitle,
		evaluationMetrics,
		nextOffset,
		type ArtifactKind,
		type ArtifactPage,
		type Run
	} from './workbench';

	let { id }: { id: string } = $props();
	let run = $state<Run>();
	let statusError = $state('');
	let retry = $state(0);
	let kind = $state<ArtifactKind>('summary');
	let offset = $state(0);
	let pageNo = $state(1);
	let artifact = $state<ArtifactPage>();
	let artifactError = $state('');
	let artifactRetry = $state(0);
	const subsequentOffset = $derived(artifact ? nextOffset(offset, artifact) : undefined);

	const kindLabels = {
		summary: m.u5_factor_summary,
		evaluation: m.u5_factor_evaluation,
		portfolio: m.u5_factor_portfolio,
		panel: m.u5_factor_panel
	};

	$effect(() => {
		const runId = id;
		void retry;
		run = undefined;
		statusError = '';
		let active = true;
		let timer: ReturnType<typeof setTimeout>;

		async function poll() {
			try {
				const result = await researchStatus(runId);
				if (!active) return;
				run = result;
				if (result.status === 'running') timer = setTimeout(poll, 2000);
			} catch (error) {
				if (active) statusError = String((error as Error).message);
			}
		}

		void poll();
		return () => {
			active = false;
			clearTimeout(timer);
		};
	});

	$effect(() => {
		const status = run?.status;
		const runId = id;
		const selectedKind = kind;
		const pageOffset = offset;
		void artifactRetry;
		artifact = undefined;
		artifactError = '';
		if (status !== 'done') return;

		let active = true;
		researchArtifact(runId, selectedKind, pageOffset).then(
			(result) => {
				if (active) artifact = result;
			},
			(error: Error) => {
				if (active) artifactError = error.message;
			}
		);
		return () => {
			active = false;
		};
	});

	function selectKind(value: ArtifactKind) {
		kind = value;
		offset = 0;
		pageNo = 1;
	}

	function sign(value: number | null) {
		return value === null || value === 0 ? '' : value > 0 ? 'up' : 'down';
	}

	function scalars(row: unknown): [string, string][] {
		if (!row || typeof row !== 'object') return [];
		return Object.entries(row as Record<string, unknown>)
			.filter(([, v]) => ['string', 'number', 'boolean'].includes(typeof v))
			.slice(0, 12)
			.map(([k, v]) => [k, typeof v === 'number' ? metric(v) : String(v)]);
	}

	function metric(value: number | null) {
		return value === null ? '-' : value.toLocaleString(undefined, { maximumSignificantDigits: 6 });
	}
</script>

<section id="factor-results" class="bb-panel min-w-0" aria-labelledby="factor-results-heading">
	<div class="bb-panel-head">
		<h2 id="factor-results-heading" class="bb-panel-title">{m.u5_factor_results()}</h2>
		{#if statusError}
			<span></span>
		{:else if !run || run.status === 'running'}
			<span class="badge badge-sm badge-soft badge-info">
				<span class="loading loading-spinner loading-xs"></span>{run
					? m.opt_running()
					: m.u5_factor_loading()}
			</span>
		{:else if run.status === 'failed'}
			<span class="badge badge-sm badge-soft badge-error">{m.opt_failed()}</span>
		{:else}
			<span class="badge badge-sm badge-soft badge-success">{m.opt_done()}</span>
		{/if}
		<span class="bb-muted ml-auto flex min-w-0 items-center gap-1 text-xs">
			{m.dr_factor_run_id()}
			<Trunc text={id} mono max="12rem" />
			<CopyButton text={id} size="xs" />
		</span>
	</div>
	{#if statusError}
		<EmptyState tone="error" title={m.u5_factor_request_failed()} description={statusError}>
			<button class="btn btn-sm" onclick={() => retry++}>{m.u5_factor_retry()}</button>
		</EmptyState>
	{:else if !run}
		<div class="space-y-3 p-4" role="status" aria-label={m.u5_factor_loading()}>
			<div class="skeleton h-4 w-48"></div>
			<div class="skeleton h-4 w-full max-w-md"></div>
		</div>
	{:else if run.status === 'running'}
		<p role="status" class="bb-muted flex items-center gap-2 p-4 text-sm">
			<span class="loading loading-spinner loading-xs"></span>{m.u5_factor_running()}
		</p>
	{:else if run.status === 'failed'}
		<EmptyState
			tone="error"
			title={m.u5_factor_run_failed()}
			description={run.error || undefined}
		/>
	{:else}
		<div
			role="tablist"
			aria-label={m.u5_factor_artifact()}
			class="tabs tabs-border border-b border-base-300 px-2"
		>
			{#each artifactKinds as value (value)}
				<button
					role="tab"
					class="tab"
					class:tab-active={kind === value}
					aria-selected={kind === value}
					onclick={() => selectKind(value)}>{kindLabels[value]()}</button
				>
			{/each}
		</div>
		{#if artifactError}
			<EmptyState tone="error" title={artifactError}>
				<button class="btn btn-sm" onclick={() => artifactRetry++}>{m.u5_factor_retry()}</button>
			</EmptyState>
		{:else if !artifact}
			<div class="space-y-3 p-4" role="status" aria-label={m.u5_factor_loading()}>
				<div class="skeleton h-4 w-56"></div>
				<div class="skeleton h-4 w-full max-w-lg"></div>
				<div class="skeleton h-4 w-full max-w-md"></div>
			</div>
		{:else if !artifact.rows?.length}
			<EmptyState title={m.u5_factor_empty_artifact()} />
		{:else}
			<div class="divide-y divide-base-300">
				{#each artifact.rows as row, i (i)}
					{@const title = artifactTitle(row) || m.u5_factor_record({ number: offset + i + 1 })}
					{@const metrics = kind === 'evaluation' ? evaluationMetrics(row) : []}
					<article class="min-w-0 space-y-2 py-3">
						<h3 class="break-words px-4 text-sm font-semibold">{title}</h3>
						{#if metrics.length}
							<div class="max-w-full overflow-x-auto" role="region" aria-label={title} tabindex="0">
								<table class="table table-sm">
									<thead>
										<tr>
											<th>{m.u5_factor_column()}</th><th>{m.u5_factor_label()}</th>
											<th class="num">IC</th><th class="num">Rank IC</th>
											{#each Array.from({ length: Math.max(...metrics.map((e) => e.quintiles.length), 0) }, (_, q) => q) as q (q)}
												<th class="num" title={m.u5_factor_quintiles()}>Q{q + 1}</th>
											{/each}
										</tr>
									</thead>
									<tbody>
										{#each metrics as entry, _i (_i)}
											<tr>
												<td class="font-medium">{entry.column}</td><td>{entry.label}</td>
												<td class="num {sign(entry.ic)}">{metric(entry.ic)}</td><td
													class="num {sign(entry.rankIC)}">{metric(entry.rankIC)}</td
												>
												{#each entry.quintiles as q, qi (qi)}
													<td class="num {sign(q)}">{metric(q)}</td>
												{/each}
											</tr>
										{/each}
									</tbody>
								</table>
							</div>
						{/if}
						{#if !metrics.length && scalars(row).length}
							<dl class="bb-dl px-4 text-xs">
								{#each scalars(row) as [k, v] (k)}
									<dt class="font-mono">{k}</dt>
									<dd class="break-all font-mono">{v}</dd>
								{/each}
							</dl>
						{/if}
						<details class="px-4" open={kind === 'summary' && !scalars(row).length}>
							<summary class="bb-muted cursor-pointer text-xs">{m.u5_factor_json()}</summary>
							<CopyButton text={() => JSON.stringify(row, null, 2)} size="xs" class="mt-1" />
							<pre
								class="mt-2 max-h-96 max-w-full overflow-auto rounded bg-base-200 p-3 text-xs"
								tabindex="0">{JSON.stringify(row, null, 2)}</pre>
						</details>
					</article>
				{/each}
			</div>
		{/if}
		{#if offset > 0 || subsequentOffset !== undefined}
			<div class="flex flex-wrap items-center justify-end gap-2 border-t border-base-300 px-3 py-2">
				<span class="bb-subtle mr-auto text-xs num">{m.u5_factor_page_n({ n: pageNo })}</span>
				{#if offset > 0}
					<button
						class="btn btn-sm btn-ghost"
						onclick={() => {
							offset = 0;
							pageNo = 1;
						}}>{m.u5_factor_first_page()}</button
					>
				{/if}
				{#if subsequentOffset !== undefined}
					<button
						class="btn btn-sm btn-ghost"
						onclick={() => {
							if (subsequentOffset !== undefined) {
								offset = subsequentOffset;
								pageNo++;
							}
						}}
					>
						{m.u5_factor_next_page()}
					</button>
				{/if}
			</div>
		{/if}
	{/if}
</section>
