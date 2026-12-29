<script lang="ts">
	import { onMount } from 'svelte';
	import { browser } from '$app/env';
	import { page } from '$app/state';
	import Icon from '$lib/Icon.svelte';
	import { PageHeader, Panel, EmptyState, DateTimeInput, Notice } from '$lib/ui';
	import { getApi, postApi } from '$lib/netio';
	import { displayTimezone } from '$lib/stores/timezone';
	import { formatInstant, fmtDateStr, parseInputTime, TFToSecs } from '$lib/dateutil';
	import { seriesCell } from '$lib/series/values';
	import { seriesCSV, type SeriesExportRow } from '$lib/series/export';
	import * as m from '../../../../lib/paraglide/messages.js';
	import { getLocale, localizeHref } from '$lib/paraglide/runtime';

	type Source = {
		name: string;
		timeframe: string;
		timeframes: string[];
		flexible: boolean;
		download: boolean;
		visibility: string;
	};
	type Schema = {
		table: string;
		stored_timeframe: string;
		fields: { name: string; type: string; nullability: string; role?: string }[];
	};
	type Span = { start_ms: number; end_ms: number; state: string };
	type Coverage = { spans: Span[]; truncated: boolean; sparse: boolean };

	const inputFormat = 'YYYY-MM-DDTHH:mm';
	const endDefault = Math.floor(Date.now() / 60000) * 60000;
	// 1 分钟以下周期的时间列带毫秒，避免重复显示。
	const subMinute = $derived.by(() => {
		const secs = TFToSecs(inspectedFrame);
		return secs > 0 && secs < 60;
	});
	function fmtRowTime(ms?: number) {
		if (!ms) return '-';
		return fmtDateStr(ms, subMinute ? 'YYYY-MM-DD HH:mm:ss.SSS' : undefined, $displayTimezone);
	}
	const startDefault = endDefault - 30 * 86400000;
	let sources = $state<Source[]>([]);
	let catalogLoading = $state(true);
	let catalogError = $state(false);
	let source = $state('kline');
	let frame = $state('1h');
	let sid = $state<number>();
	let startMS = $state(startDefault);
	let endMS = $state(endDefault);
	let startEdit = $state<string>();
	let endEdit = $state<string>();
	let fields = $state('');
	let limit = $state(100);
	let loading = $state(false);
	let error = $state('');
	let schema = $state<Schema>();
	let rows = $state<SeriesExportRow[]>([]);
	let columns = $state<string[]>([]);
	let coverage = $state<Coverage>();
	let coverageError = $state(false);
	let valuesError = $state(false);
	let inspectedSID = $state<number>();
	let inspectedSymbol = $state('');
	let inspectedSource = $state('');
	let inspectedFrame = $state('');
	let inspectedLimit = $state(100);
	let exportError = $state(false);
	// 导出视图里勾选要写入 CSV 的字段；每次载入后默认全选
	let chosen = $state<string[]>([]);
	const exportColumns = $derived(columns.filter((field) => chosen.includes(field)));
	const previewRows = 8;
	// the query string is not available while prerendering
	const exportView = $derived(
		typeof window !== 'undefined' && page.url.searchParams.get('view') === 'export'
	);
	let downloadAvailable = $state(false);
	let downloadPending = $state(false);
	let downloadError = $state('');
	let downloadID = $state<number>();
	let lastSubmission: { signature: string; key: string } | undefined;
	let selected = $derived(sources.find((item) => item.name === source));
	let start = $derived(startEdit ?? formatInstant(startMS, inputFormat, $displayTimezone));
	let end = $derived(endEdit ?? formatInstant(endMS, inputFormat, $displayTimezone));
	let knownDownloadUnavailable = $derived(
		inspectedSID === sid &&
			inspectedSource === source &&
			inspectedFrame === frame &&
			!downloadAvailable
	);

	function changeSource() {
		const next = sources.find((item) => item.name === source);
		if (next) frame = next.timeframe;
		fields = '';
	}

	function selection() {
		const from = startEdit === undefined ? startMS : parseInputTime(startEdit);
		const to = endEdit === undefined ? endMS : parseInputTime(endEdit);
		if (sid !== undefined && (!Number.isInteger(sid) || sid <= 0 || !from || !to || from >= to)) {
			error = m.advanced_data_invalid_window();
			return;
		}
		return {
			source,
			timeframe: frame.trim(),
			sid: sid ?? 0,
			start: sid ? from : 0,
			end: sid ? to : 0
		};
	}

	async function loadCatalog() {
		catalogLoading = true;
		catalogError = false;
		const result = await getApi('/dev/data_source_capabilities');
		catalogError = result.code !== 200;
		sources = result.data ?? [];
		catalogLoading = false;
	}

	async function inspect() {
		error = '';
		exportError = false;
		const query = selection();
		if (!query) return;
		const rowLimit = limit || 100;
		loading = true;
		schema = undefined;
		coverage = undefined;
		rows = [];
		const res = await getApi('/dev/data_series_diagnostics', { ...query, fields, limit: rowLimit });
		loading = false;
		if (res.code !== 200) {
			// the service names the rejected input (unknown sid, field, timeframe)
			error = [m.advanced_data_read_error(), res.msg].filter(Boolean).join(' ');
			return;
		}
		schema = res.schema;
		coverage = res.coverage;
		coverageError = !!res.coverage_error;
		valuesError = !!res.values_error;
		rows = res.data ?? [];
		columns = res.fields ?? [];
		chosen = [...columns];
		inspectedSID = query.sid;
		inspectedSymbol = res.symbol ?? '';
		inspectedSource = query.source;
		inspectedFrame = query.timeframe;
		inspectedLimit = rowLimit;
		downloadAvailable = !!res.download_available;
	}

	function exportCSV() {
		if (loading || valuesError || !inspectedSID || !rows.length) return;
		exportError = false;
		try {
			const url = URL.createObjectURL(
				new Blob([seriesCSV(rows, exportView ? exportColumns : columns)], {
					type: 'text/csv;charset=utf-8'
				})
			);
			const link = document.createElement('a');
			link.href = url;
			link.download = `series-${inspectedSID}-${rows[0].time_ms}.csv`;
			try {
				link.click();
			} finally {
				setTimeout(() => URL.revokeObjectURL(url), 1000);
			}
		} catch {
			exportError = true;
		}
	}

	async function download() {
		downloadError = '';
		downloadID = undefined;
		error = '';
		const query = selection();
		if (!query?.sid || !selected?.download) return;
		const request = {
			source: query.source,
			timeframe: query.timeframe,
			sid: query.sid,
			start_ms: query.start,
			end_ms: query.end
		};
		const signature = JSON.stringify(request);
		if (lastSubmission?.signature !== signature) {
			const key = Array.from(crypto.getRandomValues(new Uint8Array(16)), (byte) =>
				byte.toString(16).padStart(2, '0')
			).join('');
			lastSubmission = { signature, key };
		}
		downloadPending = true;
		const response = await postApi('/dev/data_series_download', {
			...request,
			idempotency_key: lastSubmission.key
		});
		downloadPending = false;
		if (response.code !== 200 && response.code !== 202) {
			downloadError = m.advanced_data_download_error();
			return;
		}
		downloadID = response.data?.id;
		lastSubmission = undefined;
	}

	function coverageState(state: string) {
		if (state === 'covered') return m.advanced_data_covered();
		if (state === 'known_empty') return m.advanced_data_known_empty();
		return m.advanced_data_unverified();
	}

	function nullability(value: string) {
		if (value === 'not-null') return m.advanced_data_not_null();
		if (value === 'questdb-type-specific-null') return m.advanced_data_quest_null();
		return m.advanced_data_nullable();
	}

	// 页内视图切换：保留其余查询参数，只增删 view
	function viewHref(exporting: boolean) {
		// eslint-disable-next-line svelte/prefer-svelte-reactivity -- local scratch value inside a pure computation, not reactive state
		const query = new URLSearchParams(browser ? page.url.search : '');
		if (exporting) query.set('view', 'export');
		else query.delete('view');
		const text = query.toString();
		return localizeHref('/data/series' + (text ? '?' + text : ''));
	}

	// 仅用于对齐：一列里已载入的非空值全是数字时右对齐，不改变任何取值
	const numericColumns = $derived.by(() => {
		// eslint-disable-next-line svelte/prefer-svelte-reactivity -- local scratch value inside a pure computation, not reactive state
		const result = new Set<string>();
		for (const field of columns) {
			let numeric = false;
			for (const row of rows) {
				const kind = seriesCell(row.values ?? {}, field).kind;
				if (kind === 'missing' || kind === 'null') continue;
				numeric = kind === 'number' || kind === 'bigint';
				if (!numeric) break;
			}
			if (numeric) result.add(field);
		}
		return result;
	});

	function coverageTone(state: string) {
		if (state === 'covered') return 'badge-success';
		if (state === 'known_empty') return 'badge-warning';
		return '';
	}

	onMount(async () => {
		const query = page.url.searchParams;
		source = query.get('source') || source;
		frame = query.get('tf') || query.get('timeframe') || frame;
		sid = Number(query.get('sid')) || undefined;
		startMS = Number(query.get('start')) || startMS;
		endMS = Number(query.get('end')) || endMS;
		fields = query.get('fields') || '';
		await loadCatalog();
		if (query.has('source')) await inspect();
	});
</script>

<svelte:head><title>{m.palette_series()} · Banbot</title></svelte:head>

<div class="bb-page min-w-0">
	<PageHeader title={m.palette_series()} description={m.dr_series_desc()}>
		{#snippet actions()}
			<a
				class="btn btn-sm btn-ghost"
				href="https://docs.banbot.site/{getLocale()}/guide/bot_usage.html"
				target="_blank"
				rel="noreferrer"
			>
				<Icon name="book" class="size-4" />{m.advanced_data_cli()}
			</a>
		{/snippet}
		<nav aria-label={m.palette_series()} class="tabs tabs-border">
			<a
				class="tab"
				class:tab-active={!exportView}
				aria-current={!exportView ? 'page' : undefined}
				href={viewHref(false)}>{m.dr_tab_browse()}</a
			>
			<a
				class="tab"
				class:tab-active={exportView}
				aria-current={exportView ? 'page' : undefined}
				href={viewHref(true)}>{m.export_()}</a
			>
		</nav>
	</PageHeader>

	<Panel title={exportView ? m.series_export_title() : m.query()}>
		{#snippet actions()}
			{#if catalogLoading}
				<span role="status" class="bb-muted flex items-center gap-2 text-xs">
					<span class="loading loading-spinner loading-xs"></span>{m.loading()}
				</span>
			{/if}
		{/snippet}
		{#if catalogError && !catalogLoading}
			<div class="mb-3 flex flex-wrap items-center gap-3 text-sm text-error" role="alert">
				<Icon name="alert" class="size-4" />
				<span class="min-w-0 flex-1">{m.advanced_data_catalog_error()} {m.dr_retry_hint()}</span>
				<button class="btn btn-sm" onclick={loadCatalog}>{m.refresh()}</button>
			</div>
		{/if}
		<form
			onsubmit={(event) => {
				event.preventDefault();
				void inspect();
			}}
			class="flex flex-col gap-3"
		>
			<fieldset
				disabled={loading || downloadPending}
				class="grid min-w-0 gap-x-4 gap-y-3 sm:grid-cols-2 lg:grid-cols-4"
			>
				<label class="flex min-w-0 flex-col gap-1 text-sm">
					<span class="bb-muted">{m.advanced_data_source()}</span>
					<select class="select select-sm w-full" bind:value={source} onchange={changeSource}>
						{#each sources as item (item.name)}<option value={item.name}>{item.name}</option>{/each}
					</select>
				</label>
				<label class="flex min-w-0 flex-col gap-1 text-sm">
					<span class="bb-muted">{m.timeframe()}</span>
					{#if selected?.flexible}
						<input
							class="input input-sm w-full"
							bind:value={frame}
							list="diagnostic-frames"
							required
						/>
						<datalist id="diagnostic-frames">
							{#each selected.timeframes as tf (tf)}<option value={tf}></option>{/each}
						</datalist>
					{:else}
						<select class="select select-sm w-full" bind:value={frame}>
							{#each selected?.timeframes ?? [] as tf (tf)}<option value={tf}>{tf}</option>{/each}
						</select>
					{/if}
				</label>
				<label class="flex min-w-0 flex-col gap-1 text-sm">
					<span class="bb-muted"
						>{exportView ? m.diag_symbol_id() : m.advanced_data_optional_sid()}</span
					>
					<input
						class="input input-sm w-full"
						type="number"
						min="1"
						bind:value={sid}
						required={exportView}
					/>
				</label>
				<label class="flex min-w-0 flex-col gap-1 text-sm">
					<span class="bb-muted">{m.advanced_data_rows()}</span>
					<input
						class="input input-sm w-full"
						type="number"
						min="1"
						max="1000"
						bind:value={limit}
					/>
				</label>
				<label class="flex min-w-0 flex-col gap-1 text-sm">
					<span class="bb-muted">{m.start_time()} ({$displayTimezone})</span>
					<DateTimeInput
						class="input input-sm w-full"
						bind:value={() => start, (value) => (startEdit = value)}
					/>
				</label>
				<label class="flex min-w-0 flex-col gap-1 text-sm">
					<span class="bb-muted">{m.end_time()} ({$displayTimezone})</span>
					<DateTimeInput
						class="input input-sm w-full"
						bind:value={() => end, (value) => (endEdit = value)}
					/>
				</label>
				{#if !exportView || fields}
					<label class="flex min-w-0 flex-col gap-1 text-sm sm:col-span-2">
						<span class="bb-muted">{m.advanced_data_fields()}</span>
						<input
							class="input input-sm w-full"
							bind:value={fields}
							placeholder={m.advanced_data_all_fields()}
						/>
					</label>
				{/if}
			</fieldset>
			{#if error || downloadError}<Notice tone="error" compact>{error || downloadError}</Notice
				>{/if}
			{#if exportError}<Notice tone="error" compact>{m.series_export_error()}</Notice>{/if}
			<div class="flex flex-wrap items-center justify-end gap-2">
				{#if downloadID}
					<a
						class="link link-primary mr-auto text-sm"
						href={localizeHref('/data/download?id=' + downloadID)}
						>{m.advanced_data_task({ id: downloadID })}</a
					>
				{/if}
				{#if selected?.download && !exportView}
					<button
						class="btn btn-sm"
						type="button"
						title={m.series_download_hint()}
						onclick={download}
						disabled={!sid || knownDownloadUnavailable || downloadPending || loading}
					>
						{#if downloadPending}<span class="loading loading-spinner loading-xs"></span>{/if}
						{downloadPending ? m.loading() : m.download()}
					</button>
				{/if}
				<button
					class="btn btn-sm"
					class:btn-primary={!exportView}
					type="submit"
					disabled={loading || !selected || downloadPending}
				>
					{#if loading}<span class="loading loading-spinner loading-xs"></span>{/if}{exportView
						? m.series_export_load()
						: m.query()}
				</button>
			</div>
		</form>
	</Panel>

	{#if loading}
		<Panel>
			<div class="space-y-3" role="status" aria-label={m.loading()}>
				<div class="skeleton h-4 w-56"></div>
				<div class="skeleton h-4 w-full max-w-2xl"></div>
				<div class="skeleton h-4 w-full max-w-xl"></div>
				<div class="skeleton h-4 w-full max-w-2xl"></div>
			</div>
		</Panel>
	{:else if schema && exportView && inspectedSID}
		<!-- 导出视图：导出主体在前，数据预览降为次要 -->
		<Panel title={m.series_export_file_title()} flush>
			{#if valuesError}
				<EmptyState
					tone="error"
					title={m.advanced_data_values_error()}
					description={m.dr_retry_hint()}
				>
					<button class="btn btn-sm" type="button" onclick={() => void inspect()}
						>{m.refresh()}</button
					>
				</EmptyState>
			{:else if rows.length === 0}
				<EmptyState
					icon="table"
					title={m.series_export_empty()}
					description={m.series_export_empty_desc()}
				/>
			{:else}
				<div class="grid min-w-0 lg:grid-cols-[minmax(0,1fr)_22rem]">
					<fieldset class="min-w-0 p-4">
						<div class="mb-2 flex flex-wrap items-center gap-x-3 gap-y-1">
							<legend class="float-left text-[0.8125rem] font-semibold"
								>{m.series_export_fields_title()}</legend
							>
							<span class="bb-subtle text-xs tabular-nums"
								>{exportColumns.length} / {columns.length}</span
							>
							<span class="ml-auto flex gap-1">
								<button
									class="btn btn-xs btn-ghost"
									type="button"
									disabled={exportColumns.length === columns.length}
									onclick={() => (chosen = [...columns])}>{m.dashm_select_all()}</button
								>
								<button
									class="btn btn-xs btn-ghost"
									type="button"
									disabled={exportColumns.length === 0}
									onclick={() => (chosen = [])}>{m.series_export_clear()}</button
								>
							</span>
						</div>
						<div
							class="grid gap-x-4 gap-y-1.5 [grid-template-columns:repeat(auto-fill,minmax(11rem,1fr))]"
						>
							{#each columns as field (field)}
								<label class="flex min-w-0 cursor-pointer items-center gap-2 text-[0.8125rem]">
									<input
										type="checkbox"
										class="checkbox checkbox-xs"
										value={field}
										bind:group={chosen}
									/>
									<span class="truncate" title={field}>{field}</span>
								</label>
							{/each}
						</div>
						<p class="bb-subtle mt-3 text-xs">{m.series_export_fields_hint()}</p>
					</fieldset>
					<div
						class="flex min-w-0 flex-col gap-3 border-t border-base-300 p-4 lg:border-t-0 lg:border-l"
					>
						<dl class="bb-dl">
							<dt>{m.symbol()}</dt>
							<dd>
								{#if inspectedSymbol}{inspectedSymbol} ·
								{/if}SID {inspectedSID}
							</dd>
							<dt>{m.advanced_data_source()}</dt>
							<dd>{inspectedSource} · {inspectedFrame}</dd>
							<dt>{m.series_export_range()}</dt>
							<dd>
								<span class="whitespace-nowrap"
									>{fmtDateStr(rows[0].time_ms, undefined, $displayTimezone)}</span
								>
								–
								<span class="whitespace-nowrap"
									>{fmtDateStr(
										rows[rows.length - 1].end_ms || rows[rows.length - 1].time_ms,
										undefined,
										$displayTimezone
									)}</span
								>
								<span class="bb-subtle">({$displayTimezone})</span>
							</dd>
							<dt>{m.series_export_rows()}</dt>
							<dd>
								{m.series_export_rows_value({ count: rows.length, fields: exportColumns.length })}
							</dd>
							<dt>{m.series_export_file_name()}</dt>
							<dd class="font-mono text-xs">series-{inspectedSID}-{rows[0].time_ms}.csv</dd>
						</dl>
						{#if rows.length >= inspectedLimit}
							<p class="flex items-start gap-1.5 text-xs text-warning" role="status">
								<Icon name="alert" class="mt-0.5 size-3.5 shrink-0" />{m.series_export_limit({
									count: inspectedLimit
								})}
							</p>
						{/if}
						<p class="bb-muted text-xs">{m.series_export_scope()}</p>
						<button class="btn btn-primary mt-auto w-full" type="button" onclick={exportCSV}>
							<Icon name="download" class="size-4" />{m.series_export_csv()}
						</button>
					</div>
				</div>
			{/if}
		</Panel>
		{#if rows.length && !valuesError}
			<Panel title={m.series_export_preview({ count: Math.min(previewRows, rows.length) })} flush>
				<table class="table table-xs">
					<thead
						><tr
							><th>{m.start_time()}</th><th>{m.end_time()}</th><th>{m.advanced_data_closed()}</th>
							{#each exportColumns as field (field)}<th class:num={numericColumns.has(field)}
									>{field}</th
								>{/each}
						</tr></thead
					>
					<tbody>
						{#each rows.slice(0, previewRows) as row (row.time_ms)}
							<tr class="bb-muted">
								<td class="whitespace-nowrap"
									>{fmtDateStr(row.time_ms, undefined, $displayTimezone)}</td
								>
								<td class="whitespace-nowrap"
									>{fmtDateStr(row.end_ms, undefined, $displayTimezone)}</td
								>
								<td>{row.closed ? m.yes() : m.no()}</td>
								{#each exportColumns as field (field)}
									{@const cell = seriesCell(row.values ?? {}, field)}
									{#if cell.kind === 'missing' || cell.kind === 'null'}
										<td class="bb-subtle" class:num={numericColumns.has(field)}
											>{cell.kind === 'missing' ? m.series_missing() : m.series_null()}</td
										>
									{:else if numericColumns.has(field)}
										<td class="num">{cell.text}</td>
									{:else}
										<td><div class="max-w-64 truncate" title={cell.text}>{cell.text}</div></td>
									{/if}
								{/each}
							</tr>
						{/each}
					</tbody>
				</table>
			</Panel>
		{/if}
	{:else if schema}
		<div class="grid min-w-0 items-start gap-4" class:lg:grid-cols-2={!!inspectedSID}>
			<section class="bb-panel min-w-0">
				<div class="bb-panel-head">
					<h2 class="bb-panel-title">
						{m.advanced_data_schema()}<span class="bb-subtle ml-2 font-normal tabular-nums"
							>{schema.fields.length}</span
						>
					</h2>
					<span class="bb-muted break-all text-xs">{schema.table} · {schema.stored_timeframe}</span>
				</div>
				{#if schema.fields.length === 0}
					<p class="bb-muted p-4 text-sm">{m.advanced_data_no_fields()}</p>
				{:else}
					<div class="bb-scroll-x max-h-72 overflow-auto">
						<table class="table table-sm table-pin-rows">
							<thead
								><tr
									><th>{m.advanced_data_field()}</th><th>{m.advanced_data_type()}</th><th
										>{m.advanced_data_nullability()}</th
									></tr
								></thead
							>
							<tbody>
								{#each schema.fields as field (field.name)}
									<tr
										><td class="break-all font-medium">{field.name}</td><td
											class="whitespace-nowrap">{field.type}</td
										><td>{nullability(field.nullability)}</td></tr
									>
								{/each}
							</tbody>
						</table>
					</div>
				{/if}
				{#if !inspectedSID}
					<p class="bb-muted border-t border-base-300 px-4 py-2.5 text-[0.8125rem]">
						{m.dr_schema_only()}
					</p>
				{/if}
			</section>
			{#if inspectedSID}
				<section class="bb-panel min-w-0">
					<div class="bb-panel-head">
						<h2 class="bb-panel-title">{m.advanced_data_coverage()}</h2>
						<span class="bb-muted break-all text-xs"
							>{#if inspectedSymbol}{inspectedSymbol} ·
							{/if}SID {inspectedSID}</span
						>
					</div>
					{#if coverageError}
						<p class="p-4 text-sm text-error" role="alert">{m.advanced_data_coverage_error()}</p>
					{:else if coverage?.sparse}
						<p class="bb-muted p-4 text-sm">{m.advanced_data_sparse()}</p>
					{:else if coverage}
						{#if coverage.truncated}
							<p class="border-b border-base-300 px-4 py-2 text-[0.8125rem] text-warning">
								{m.advanced_data_truncated()}
							</p>
						{/if}
						<p class="border-b border-base-300 px-4 py-2 text-[0.8125rem]">
							{m.series_coverage_summary({
								covered: coverage.spans.filter((x) => x.state === 'covered').length,
								gaps: coverage.spans.filter((x) => x.state !== 'covered').length
							})}
						</p>
						<div class="bb-scroll-x max-h-72 overflow-auto">
							<table class="table table-sm table-pin-rows">
								<thead
									><tr><th>{m.start_time()}</th><th>{m.end_time()}</th><th>{m.status()}</th></tr
									></thead
								>
								<tbody>
									{#each coverage.spans as span (span.start_ms)}
										<tr>
											<td class="whitespace-nowrap"
												>{fmtDateStr(span.start_ms, undefined, $displayTimezone)}</td
											>
											<td class="whitespace-nowrap"
												>{fmtDateStr(span.end_ms, undefined, $displayTimezone)}</td
											>
											<td
												><span
													class="badge badge-sm badge-soft whitespace-nowrap {coverageTone(
														span.state
													)}">{coverageState(span.state)}</span
												></td
											>
										</tr>
									{/each}
								</tbody>
							</table>
						</div>
					{/if}
				</section>
			{/if}
		</div>
		{#if inspectedSID}
			<Panel title={m.advanced_data_values()} flush>
				{#snippet actions()}
					<span class="bb-muted text-xs"
						>{m.series_export_count({ count: rows.length.toLocaleString() })} · {inspectedSource} · {inspectedFrame}</span
					>
					{#if !exportView}
						<button
							class="btn btn-xs"
							type="button"
							onclick={exportCSV}
							disabled={valuesError || !rows.length}
						>
							<Icon name="download" class="size-3.5" />{m.series_export_csv()}
						</button>
					{/if}
				{/snippet}
				{#if rows.length >= inspectedLimit && !valuesError}
					<p class="border-b border-base-300 px-4 py-2 text-[0.8125rem] text-warning">
						{m.series_export_limit({ count: inspectedLimit })}
					</p>
				{/if}
				{#if valuesError}
					<EmptyState
						tone="error"
						title={m.advanced_data_values_error()}
						description={m.dr_retry_hint()}
					>
						<button class="btn btn-sm" type="button" onclick={() => void inspect()}
							>{m.refresh()}</button
						>
					</EmptyState>
				{:else if rows.length === 0}
					<EmptyState icon="table" title={m.advanced_data_no_rows()} />
				{:else}
					<div class="bb-scroll-x max-h-[70dvh] overflow-auto">
						<table class="table table-sm table-pin-rows">
							<thead
								><tr
									><th>{m.start_time()}</th><th>{m.end_time()}</th><th
										>{m.advanced_data_closed()}</th
									>
									{#each columns as field (field)}<th class:num={numericColumns.has(field)}
											>{field}</th
										>{/each}
								</tr></thead
							>
							<tbody>
								{#each rows as row (row.time_ms)}
									<tr>
										<td class="whitespace-nowrap">{fmtRowTime(row.time_ms)}</td>
										<td class="whitespace-nowrap"
											>{row.end_ms && row.end_ms !== row.time_ms ? fmtRowTime(row.end_ms) : '-'}</td
										>
										<td
											>{row.end_ms && row.end_ms !== row.time_ms
												? row.closed
													? m.yes()
													: m.no()
												: '-'}</td
										>
										{#each columns as field (field)}
											{@const cell = seriesCell(row.values ?? {}, field)}
											{#if cell.kind === 'missing' || cell.kind === 'null'}
												<td
													class="bb-subtle text-xs"
													class:num={numericColumns.has(field)}
													title={cell.kind}
													>{cell.kind === 'missing' ? m.series_missing() : m.series_null()}</td
												>
											{:else if numericColumns.has(field)}
												<td class="num" title={cell.kind}>{cell.text}</td>
											{:else}
												<td title={cell.text}><div class="max-w-72 truncate">{cell.text}</div></td>
											{/if}
										{/each}
									</tr>
								{/each}
							</tbody>
						</table>
					</div>
				{/if}
			</Panel>
		{/if}
	{:else if !error}
		<Panel>
			<EmptyState
				icon="table"
				title={m.dr_series_idle()}
				description={exportView ? m.dr_export_idle_desc() : m.dr_series_idle_desc()}
			/>
		</Panel>
	{/if}
</div>
