<script lang="ts">
	import { browser } from '$app/env';
	import { page } from '$app/state';
	import { formatInstant, parseInputTime } from '$lib/dateutil';
	import { getApi } from '$lib/netio';
	import * as m from '../../../../../lib/paraglide/messages.js';
	import { getLocale, localizeHref } from '$lib/paraglide/runtime';
	import { displayTimezone } from '$lib/stores/timezone';

	type Summary = {
		id: string;
		kind: 'refresh-review' | 'funding';
		archive?: string;
		start_ms?: number;
		end_ms?: number;
		modified_ms: number;
	};
	type Detail = Summary & ({
		kind: 'funding';
		report: {
			matched: number;
			missing_from_ledger: unknown[] | null;
			conflicts: unknown[] | null;
			ledger_only_ids: string[] | null;
		};
	} | {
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
	});
	type Filters = { archive?: string; start?: number; end?: number };
	type State<T> = { status: 'loading' } | { status: 'loaded'; value: T } | { status: 'failed'; code: number };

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
		void getApi('/dev/data_audit_reports', query).then((response) => {
			if (!active) return;
			list = response.code === 200 && Array.isArray(response.data)
				? { status: 'loaded', value: response.data }
				: { status: 'failed', code: response.code };
		});
		return () => { active = false; };
	});

	$effect(() => {
		const id = selected;
		void detailReload;
		detail = { status: 'loading' };
		if (id === null) return;
		let active = true;
		void getApi('/dev/data_audit_report', { id }).then((response) => {
			if (!active) return;
			detail = response.code === 200 && response.data?.id === id && response.data.report
				? { status: 'loaded', value: response.data }
				: { status: 'failed', code: response.code };
		});
		return () => { active = false; };
	});

	function apply(event: SubmitEvent) {
		event.preventDefault();
		validation = '';
		const from = start ? parseInputTime(start, $displayTimezone) : undefined;
		const to = end ? parseInputTime(end, $displayTimezone) : undefined;
		if ((from != null && (!Number.isFinite(from) || from < 0)) ||
			(to != null && (!Number.isFinite(to) || to < 0))) {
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
		return value == null ? '—' : formatInstant(value, 'YYYY-MM-DD HH:mm:ss.SSS', zone);
	}
</script>

<svelte:head><title>{m.u4_audit_title()} | BanBot</title></svelte:head>

<header class="flex flex-wrap items-baseline justify-between gap-2">
	<h1 class="text-xl font-semibold">{m.u4_audit_title()}</h1>
	<a class="link link-primary text-sm" href="https://docs.banbot.site/{getLocale()}/guide/bot_usage">
		{m.u4_diagnostics_cli()}
	</a>
</header>

<form class="space-y-3 border-b border-base-300 pb-4" onsubmit={apply}>
	<div class="grid gap-3 md:grid-cols-3">
		<label class="grid min-w-0 gap-1 text-sm">
			{m.u4_audit_archive()}
			<input class="input input-sm w-full" bind:value={archive} maxlength="128" />
		</label>
		<label class="grid min-w-0 gap-1 text-sm">
			{m.start_time()} ({$displayTimezone})
			<input class="input input-sm w-full min-w-0" type="datetime-local" bind:value={start} />
		</label>
		<label class="grid min-w-0 gap-1 text-sm">
			{m.end_time()} ({$displayTimezone})
			<input class="input input-sm w-full min-w-0" type="datetime-local" bind:value={end} />
		</label>
	</div>
	<button class="btn btn-primary btn-sm" type="submit">{m.u4_audit_apply()}</button>
	{#if validation}
		<p role="alert" class="text-sm text-error">{validation}</p>
	{/if}
</form>

{#snippet metadata(report: Summary)}
	<dl class="grid gap-2 text-sm sm:grid-cols-2">
		{#if report.archive}
			<div class="min-w-0">
				<dt class="text-base-content/75">{m.u4_audit_archive()}</dt>
				<dd class="wrap-anywhere">{report.archive}</dd>
			</div>
		{/if}
		<div class="min-w-0">
			<dt class="text-base-content/75">{m.u4_audit_modified()} ({$displayTimezone})</dt>
			<dd class="tabular-nums">{timeLabel(report.modified_ms, $displayTimezone)}</dd>
		</div>
		{#if report.start_ms != null || report.end_ms != null}
			<div class="min-w-0">
				<dt class="text-base-content/75">{m.u4_audit_window()} ({$displayTimezone})</dt>
				<dd class="tabular-nums">
					{timeLabel(report.start_ms, $displayTimezone)} – {timeLabel(report.end_ms, $displayTimezone)}
				</dd>
			</div>
		{/if}
	</dl>
{/snippet}

{#snippet count(label: string, value: number)}
	<div class="min-w-0">
		<dt class="text-base-content/75">{label}</dt>
		<dd class="font-medium tabular-nums">{value}</dd>
	</div>
{/snippet}

{#if selected !== null}
	<section class="space-y-3 border-b border-base-300 pb-4" aria-labelledby="audit-detail">
		<div class="flex flex-wrap items-baseline justify-between gap-2">
			<h2 id="audit-detail" class="min-w-0 wrap-anywhere text-lg font-semibold">{selected || m.u4_audit_title()}</h2>
			<a class="link link-primary text-sm" href={localizeHref('/data/diagnostics/audit')}>{m.close()}</a>
		</div>
		{#if detail.status === 'loading'}
			<p role="status" class="text-sm">{m.loading()}</p>
		{:else if detail.status === 'failed'}
			<p role="alert" class="text-sm text-error">
				{detail.code === 404 ? m.u4_audit_not_found() : detail.code === 422 ? m.u4_audit_invalid_report() : m.u4_audit_detail_failed()}
			</p>
			<button class="btn btn-sm" type="button" onclick={() => detailReload++}>{m.refresh()}</button>
		{:else}
			<p class="text-sm font-medium">{kindLabel(detail.value.kind)}</p>
			{@render metadata(detail.value)}
			<dl class="grid grid-cols-2 gap-3 border-t border-base-300 pt-3 text-sm sm:grid-cols-4">
				{#if detail.value.kind === 'funding'}
					{@render count(m.u4_audit_matched(), detail.value.report.matched)}
					{@render count(m.u4_audit_missing(), detail.value.report.missing_from_ledger?.length ?? 0)}
					{@render count(m.u4_audit_conflicts(), detail.value.report.conflicts?.length ?? 0)}
					{@render count(m.u4_audit_ledger_only(), detail.value.report.ledger_only_ids?.length ?? 0)}
				{:else}
					{@render count(m.u4_audit_baseline(), detail.value.report.review.baseline_rows)}
					{@render count(m.u4_audit_candidate(), detail.value.report.review.candidate_rows)}
					{@render count(m.u4_audit_changes(), detail.value.report.review.changes?.length ?? 0)}
					{@render count(m.u4_audit_baseline_only(), detail.value.report.review.baseline_only_rows_not_deleted)}
					{@render count(m.u4_audit_baseline_alerts(), detail.value.report.baseline_alerts?.length ?? 0)}
					{@render count(m.u4_audit_candidate_alerts(), detail.value.report.candidate_alerts?.length ?? 0)}
					<div class="col-span-full min-w-0">
						<dt class="text-base-content/75">{m.u4_audit_sha()}</dt>
						<dd class="wrap-anywhere font-mono">{detail.value.report.stage_sha256}</dd>
					</div>
				{/if}
			</dl>
			<details class="rounded border border-base-300">
				<summary class="cursor-pointer p-3 text-sm font-semibold">{m.u4_audit_evidence()}</summary>
				<pre class="max-h-[32rem] overflow-auto whitespace-pre-wrap wrap-anywhere border-t border-base-300 bg-base-200 p-3 text-xs">{JSON.stringify(detail.value.report, null, 2)}</pre>
			</details>
		{/if}
	</section>
{/if}

{#if list.status === 'loading'}
	<p role="status" class="text-sm">{m.loading()}</p>
{:else if list.status === 'failed'}
	<p role="alert" class="text-sm text-error">{m.u4_audit_list_failed()}</p>
	<button class="btn btn-sm" type="button" onclick={() => filters = { ...filters }}>{m.refresh()}</button>
{:else if list.value.length === 0}
	<p role="status" class="text-sm">{m.u4_audit_empty()}</p>
	<p class="text-sm text-base-content/75">{m.u4_audit_location()} <code>BanDataDir/audit-reports</code></p>
{:else}
	<ul class="divide-y divide-base-300">
		{#each list.value as report (report.id)}
			<li class="min-w-0 space-y-2 py-3 first:pt-0">
				<div class="flex flex-wrap items-baseline gap-x-2 gap-y-1">
					<a class="link link-primary min-w-0 wrap-anywhere font-medium" href={reportHref(report.id)}
						aria-current={selected === report.id ? 'true' : undefined}
					>{report.id}</a>
					<span class="text-sm text-base-content/75">{kindLabel(report.kind)}</span>
				</div>
				{@render metadata(report)}
			</li>
		{/each}
	</ul>
{/if}
