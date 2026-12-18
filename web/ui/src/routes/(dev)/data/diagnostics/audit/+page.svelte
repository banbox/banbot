<script lang="ts">
	import { browser } from '$app/env';
	import { page } from '$app/state';
	import { formatInstant, parseInputTime } from '$lib/dateutil';
	import { getApi } from '$lib/netio';
	import * as m from '../../../../../lib/paraglide/messages.js';
	import { goto } from '$app/navigation';
	import { localizeHref } from '$lib/paraglide/runtime';
	import Icon from '$lib/Icon.svelte';
	import { Panel, EmptyState, DateTimeInput } from '$lib/ui';
	import { displayTimezone } from '$lib/stores/timezone';

	type Summary = {
		id: string;
		kind: 'refresh-review' | 'funding';
		archive?: string;
		start_ms?: number;
		end_ms?: number;
		modified_ms: number;
	};
	type Detail = Summary &
		(
			| {
					kind: 'funding';
					report: {
						matched: number;
						missing_from_ledger: unknown[] | null;
						conflicts: unknown[] | null;
						ledger_only_ids: string[] | null;
					};
			  }
			| {
					kind: 'refresh-review';
					report: {
						stage_sha256: string;
						baseline_alerts: unknown[] | null;
						candidate_alerts: unknown[] | null;
						review: {
							baseline_rows: number;
							candidate_rows: number;
							baseline_only_rows_not_deleted: number;
							changes: unknown[] | null;
						};
					};
			  }
		);
	type Filters = { archive?: string; start?: number; end?: number };
	type State<T> =
		{ status: 'loading' } | { status: 'loaded'; value: T } | { status: 'failed'; code: number };

	let archive = $state('');
	let start = $state('');
	let end = $state('');
	let validation = $state('');
	let filters = $state<Filters>({});
	let list = $state<State<Summary[]>>({ status: 'loading' });
	let detail = $state<State<Detail>>({ status: 'loading' });
	let detailReload = $state(0);
	const selected = $derived(browser ? page.url.searchParams.get('id') : null);

	$effect(() => {
		const query = filters;
		let active = true;
		list = { status: 'loading' };
		void getApi('/dev/data_audit_reports', { ...query, limit: 512 }).then((response) => {
			if (!active) return;
			list =
				response.code === 200 && Array.isArray(response.items)
					? { status: 'loaded', value: response.items }
					: { status: 'failed', code: response.code };
		});
		return () => {
			active = false;
		};
	});

	$effect(() => {
		const id = selected;
		void detailReload;
		detail = { status: 'loading' };
		if (id === null) return;
		let active = true;
		void getApi('/dev/data_audit_report', { id }).then((response) => {
			if (!active) return;
			detail =
				response.code === 200 && response.id === id && response.report
					? { status: 'loaded', value: response as unknown as Detail }
					: { status: 'failed', code: response.code };
		});
		return () => {
			active = false;
		};
	});

	function apply(event: SubmitEvent) {
		event.preventDefault();
		validation = '';
		const from = start ? parseInputTime(start, $displayTimezone) : undefined;
		const to = end ? parseInputTime(end, $displayTimezone) : undefined;
		if (
			(from != null && (!Number.isFinite(from) || from < 0)) ||
			(to != null && (!Number.isFinite(to) || to < 0))
		) {
			validation = m.invalid_input_time();
			return;
		}
		if (from != null && to != null && from >= to) {
			validation = m.u4_audit_invalid_range();
			return;
		}
		const name = archive.trim();
		if (name && !/^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$/.test(name)) {
			validation = m.u4_audit_invalid_archive();
			return;
		}
		filters = { archive: name || undefined, start: from, end: to };
	}

	function kindLabel(kind: Summary['kind']) {
		return kind === 'refresh-review' ? m.u4_audit_refresh_review() : m.u4_audit_funding();
	}

	function reportHref(id: string) {
		return localizeHref('/data/diagnostics/audit?' + new URLSearchParams({ id }));
	}

	function timeLabel(value: number | undefined, zone: string) {
		return value == null ? '-' : formatInstant(value, 'YYYY-MM-DD HH:mm:ss', zone);
	}

	function openRow(event: MouseEvent, id: string) {
		if ((event.target as HTMLElement).closest('a, button')) return;
		void goto(reportHref(id));
	}
</script>

<svelte:head><title>{m.u4_audit_title()} | BanBot</title></svelte:head>

<form class="flex flex-col gap-2" onsubmit={apply}>
	<div class="flex flex-wrap items-end gap-x-3 gap-y-2">
		<label class="flex min-w-0 flex-col gap-1 text-sm max-sm:w-full">
			<span class="bb-muted">{m.u4_audit_archive()}</span>
			<input class="input input-sm w-full sm:w-56" bind:value={archive} maxlength="128" />
		</label>
		<label class="flex min-w-0 flex-col gap-1 text-sm max-sm:w-full">
			<span class="bb-muted">{m.start_time()} ({$displayTimezone})</span>
			<DateTimeInput class="input input-sm w-full min-w-0 sm:w-52" bind:value={start} />
		</label>
		<label class="flex min-w-0 flex-col gap-1 text-sm max-sm:w-full">
			<span class="bb-muted">{m.end_time()} ({$displayTimezone})</span>
			<DateTimeInput class="input input-sm w-full min-w-0 sm:w-52" bind:value={end} />
		</label>
		<button class="btn btn-primary btn-sm" type="submit">{m.u4_audit_apply()}</button>
	</div>
	{#if validation}
		<p role="alert" class="text-xs text-error">{validation}</p>
	{/if}
</form>

{#snippet metadata(report: Summary)}
	<dl class="bb-dl">
		{#if report.archive}
			<dt>{m.u4_audit_archive()}</dt>
			<dd>{report.archive}</dd>
		{/if}
		<dt>{m.u4_audit_modified()} ({$displayTimezone})</dt>
		<dd>{timeLabel(report.modified_ms, $displayTimezone)}</dd>
		{#if report.start_ms != null || report.end_ms != null}
			<dt>{m.u4_audit_window()} ({$displayTimezone})</dt>
			<dd>
				{timeLabel(report.start_ms, $displayTimezone)} – {timeLabel(
					report.end_ms,
					$displayTimezone
				)}
			</dd>
		{/if}
	</dl>
{/snippet}

{#snippet count(label: string, value: number, risk = false)}
	<div class="min-w-0">
		<dt class="bb-subtle text-xs">{label}</dt>
		<dd class="text-base font-semibold tabular-nums" class:text-warning={risk && value > 0}>
			{value.toLocaleString()}
		</dd>
	</div>
{/snippet}

{#if selected !== null}
	<section class="bb-panel" aria-labelledby="audit-detail">
		<div class="bb-panel-head">
			<h2 id="audit-detail" class="bb-panel-title min-w-0 wrap-anywhere">
				{selected || m.u4_audit_title()}
			</h2>
			{#if detail.status === 'loaded'}
				<span class="badge badge-sm badge-soft">{kindLabel(detail.value.kind)}</span>
			{/if}
			<a class="btn btn-ghost btn-xs" href={localizeHref('/data/diagnostics/audit')}>
				<Icon name="x" class="size-3.5" />{m.close()}
			</a>
		</div>
		{#if detail.status === 'loading'}
			<div class="bb-panel-body space-y-3" role="status" aria-label={m.loading()}>
				<div class="skeleton h-4 w-64"></div>
				<div class="skeleton h-4 w-80 max-w-full"></div>
				<div class="skeleton h-4 w-48"></div>
			</div>
		{:else if detail.status === 'failed'}
			<EmptyState
				tone="error"
				title={detail.code === 404
					? m.u4_audit_not_found()
					: detail.code === 422
						? m.u4_audit_invalid_report()
						: m.u4_audit_detail_failed()}
			>
				<button class="btn btn-sm" type="button" onclick={() => detailReload++}
					>{m.refresh()}</button
				>
			</EmptyState>
		{:else}
			<div class="bb-panel-body space-y-4">
				{@render metadata(detail.value)}
				<dl
					class="grid grid-cols-2 gap-x-6 gap-y-3 border-t border-base-300 pt-3 sm:grid-cols-4 lg:grid-cols-6"
				>
					{#if detail.value.kind === 'funding'}
						{@render count(m.u4_audit_matched(), detail.value.report.matched)}
						{@render count(
							m.u4_audit_missing(),
							detail.value.report.missing_from_ledger?.length ?? 0,
							true
						)}
						{@render count(
							m.u4_audit_conflicts(),
							detail.value.report.conflicts?.length ?? 0,
							true
						)}
						{@render count(
							m.u4_audit_ledger_only(),
							detail.value.report.ledger_only_ids?.length ?? 0,
							true
						)}
					{:else}
						{@render count(m.u4_audit_baseline(), detail.value.report.review.baseline_rows)}
						{@render count(m.u4_audit_candidate(), detail.value.report.review.candidate_rows)}
						{@render count(
							m.u4_audit_changes(),
							detail.value.report.review.changes?.length ?? 0,
							true
						)}
						{@render count(
							m.u4_audit_baseline_only(),
							detail.value.report.review.baseline_only_rows_not_deleted,
							true
						)}
						{@render count(
							m.u4_audit_baseline_alerts(),
							detail.value.report.baseline_alerts?.length ?? 0,
							true
						)}
						{@render count(
							m.u4_audit_candidate_alerts(),
							detail.value.report.candidate_alerts?.length ?? 0,
							true
						)}
						<div class="col-span-full min-w-0">
							<dt class="bb-subtle text-xs">{m.u4_audit_sha()}</dt>
							<dd class="wrap-anywhere font-mono text-xs">{detail.value.report.stage_sha256}</dd>
						</div>
					{/if}
				</dl>
				<details class="border-t border-base-300 pt-3">
					<summary class="cursor-pointer text-sm font-semibold">{m.u4_audit_evidence()}</summary>
					<pre
						class="mt-2 max-h-[32rem] overflow-auto whitespace-pre-wrap wrap-anywhere rounded bg-base-200 p-3 text-xs">{JSON.stringify(
							detail.value.report,
							null,
							2
						)}</pre>
				</details>
			</div>
		{/if}
	</section>
{/if}

<Panel
	title={m.u4_audit_title()}
	count={list.status === 'loaded' ? list.value.length : undefined}
	flush
>
	{#if list.status === 'loading'}
		<div class="space-y-3 p-4" role="status" aria-label={m.loading()}>
			<div class="skeleton h-4 w-full max-w-xl"></div>
			<div class="skeleton h-4 w-full max-w-lg"></div>
			<div class="skeleton h-4 w-full max-w-md"></div>
		</div>
	{:else if list.status === 'failed'}
		<EmptyState tone="error" title={m.u4_audit_list_failed()} description={m.dr_retry_hint()}>
			<button class="btn btn-sm" type="button" onclick={() => (filters = { ...filters })}
				>{m.refresh()}</button
			>
		</EmptyState>
	{:else if list.value.length === 0}
		<EmptyState icon="clipboard-check" title={m.u4_audit_empty()}>
			<p class="bb-muted text-[0.8125rem]">
				{m.u4_audit_location()} <code>BanDataDir/audit-reports</code>
			</p>
		</EmptyState>
	{:else}
		<table class="table table-sm">
			<thead>
				<tr>
					<th>ID</th>
					<th>{m.advanced_data_type()}</th>
					<th>{m.u4_audit_archive()}</th>
					<th>{m.u4_audit_modified()} ({$displayTimezone})</th>
					<th>{m.u4_audit_window()} ({$displayTimezone})</th>
				</tr>
			</thead>
			<tbody>
				{#each list.value as report (report.id)}
					<tr
						class="cursor-pointer"
						class:is-selected={selected === report.id}
						onclick={(event) => openRow(event, report.id)}
					>
						<td class="min-w-48">
							<a
								class="link link-primary wrap-anywhere font-medium"
								href={reportHref(report.id)}
								aria-current={selected === report.id ? 'true' : undefined}>{report.id}</a
							>
						</td>
						<td class="whitespace-nowrap">{kindLabel(report.kind)}</td>
						<td class="wrap-anywhere">{report.archive || '-'}</td>
						<td class="whitespace-nowrap">{timeLabel(report.modified_ms, $displayTimezone)}</td>
						<td class="whitespace-nowrap">
							{#if report.start_ms != null || report.end_ms != null}
								{timeLabel(report.start_ms, $displayTimezone)} – {timeLabel(
									report.end_ms,
									$displayTimezone
								)}
							{:else}-{/if}
						</td>
					</tr>
				{/each}
			</tbody>
		</table>
	{/if}
</Panel>

<style>
	tr.is-selected > :global(td) {
		background: var(--bb-selected);
	}
</style>
