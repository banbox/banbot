<script lang="ts">
	import { onMount } from 'svelte';
	import { page } from '$app/state';
	import { getApi, postApi } from '$lib/netio';
	import { displayTimezone } from '$lib/stores/timezone';
	import { formatInstant, fmtDateStr, parseInputTime } from '$lib/dateutil';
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
	let exportView = $state(false);
	$effect(() => { exportView = page.url.searchParams.get('view') === 'export'; });
	let downloadAvailable = $state(false);
	let downloadPending = $state(false);
	let downloadError = $state('');
	let downloadID = $state<number>();
	let lastSubmission: { signature: string; key: string } | undefined;
	let selected = $derived(sources.find((item) => item.name === source));
	let start = $derived(startEdit ?? formatInstant(startMS, inputFormat, $displayTimezone));
	let end = $derived(endEdit ?? formatInstant(endMS, inputFormat, $displayTimezone));
	let knownDownloadUnavailable = $derived(
		inspectedSID === sid && inspectedSource === source && inspectedFrame === frame && !downloadAvailable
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
		return { source, timeframe: frame.trim(), sid: sid ?? 0, start: sid ? from : 0, end: sid ? to : 0 };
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
			error = m.advanced_data_read_error();
			return;
		}
		schema = res.schema;
		coverage = res.coverage;
		coverageError = !!res.coverage_error;
		valuesError = !!res.values_error;
		rows = res.data ?? [];
		columns = res.fields ?? [];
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
			const url = URL.createObjectURL(new Blob([seriesCSV(rows, columns)], { type: 'text/csv;charset=utf-8' }));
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
			source: query.source, timeframe: query.timeframe, sid: query.sid,
			start_ms: query.start, end_ms: query.end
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
			...request, idempotency_key: lastSubmission.key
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

<div class="container mx-auto min-w-0 space-y-6 p-4">
	<header class="flex flex-wrap items-center justify-between gap-2">
		<h1 class="text-base font-semibold">{exportView ? m.series_export_title() : m.advanced_data_series()}</h1>
		<div class="flex flex-wrap gap-2">
			<a class="btn btn-sm btn-ghost" href={localizeHref('/data')}>{m.data()}</a>
			<a class="btn btn-sm btn-ghost" href={localizeHref('/data/diagnostics')}>{m.advanced_data_diagnostics()}</a>
			<a class="btn btn-sm btn-ghost" href="https://docs.banbot.site/{getLocale()}/guide/bot_usage.html">{m.advanced_data_cli()}</a>
		</div>
	</header>
	{#if catalogLoading}
		<p role="status">{m.loading()}</p>
	{:else if catalogError}
		<div class="alert alert-error" role="alert">{m.advanced_data_catalog_error()}
			<button class="btn btn-sm" onclick={loadCatalog}>{m.refresh()}</button>
		</div>
	{/if}

	<form onsubmit={(event) => { event.preventDefault(); void inspect(); }} class="space-y-3">
		<fieldset disabled={loading || downloadPending} class="grid min-w-0 grid-cols-1 gap-2 sm:grid-cols-2 lg:grid-cols-4">
			<label class="fieldset min-w-0">
				<span class="fieldset-legend">{m.advanced_data_source()}</span>
				<select class="select select-sm w-full" bind:value={source} onchange={changeSource}>
					{#each sources as item (item.name)}<option value={item.name}>{item.name}</option>{/each}
				</select>
			</label>
			<label class="fieldset">
				<span class="fieldset-legend">{m.timeframe()}</span>
				{#if selected?.flexible}
					<input class="input input-sm w-full" bind:value={frame} list="diagnostic-frames" required />
					<datalist id="diagnostic-frames">
						{#each selected.timeframes as tf (tf)}<option value={tf}></option>{/each}
					</datalist>
				{:else}
					<select class="select select-sm w-full" bind:value={frame}>
						{#each selected?.timeframes ?? [] as tf (tf)}<option value={tf}>{tf}</option>{/each}
					</select>
				{/if}
			</label>
			<label class="fieldset">
				<span class="fieldset-legend">{exportView ? m.diag_symbol_id() : m.advanced_data_optional_sid()}</span>
				<input class="input input-sm w-full" type="number" min="1" bind:value={sid} required={exportView} />
			</label>
			<label class="fieldset">
				<span class="fieldset-legend">{m.advanced_data_rows()}</span>
				<input class="input input-sm w-full" type="number" min="1" max="1000" bind:value={limit} />
			</label>
			<label class="fieldset">
				<span class="fieldset-legend">{m.start_time()} ({$displayTimezone})</span>
				<input class="input input-sm w-full" type="datetime-local" bind:value={() => start, (value) => (startEdit = value)} />
			</label>
			<label class="fieldset">
				<span class="fieldset-legend">{m.end_time()} ({$displayTimezone})</span>
				<input class="input input-sm w-full" type="datetime-local" bind:value={() => end, (value) => (endEdit = value)} />
			</label>
			<label class="fieldset min-w-0 sm:col-span-2">
				<span class="fieldset-legend">{m.advanced_data_fields()}</span>
				<input class="input input-sm w-full" bind:value={fields} placeholder={m.advanced_data_all_fields()} />
			</label>
		</fieldset>
		<div class="flex flex-wrap gap-2">
			<button class="btn btn-sm btn-primary" type="submit" disabled={loading || !selected || downloadPending}>{m.query()}</button>
			{#if exportView}
				<button class="btn btn-sm btn-outline" type="button" onclick={exportCSV} disabled={loading || valuesError || !rows.length}>{m.series_export_csv()}</button>
			{/if}
			{#if selected?.download}
				<button class="btn btn-sm btn-outline" type="button" onclick={download} disabled={!sid || knownDownloadUnavailable || downloadPending || loading}>
					{downloadPending ? m.loading() : m.download()}
				</button>
			{/if}
			{#if downloadID}
				<a class="btn btn-sm btn-ghost" href={localizeHref('/data/download?id=' + downloadID)}>{m.advanced_data_task({ id: downloadID })}</a>
			{/if}
		</div>
		{#if error || downloadError}<p class="text-error" role="alert">{error || downloadError}</p>{/if}
	</form>
	{#if exportError}<p class="text-error" role="alert">{m.series_export_error()}</p>{/if}

	{#if loading}
		<p role="status">{m.loading()}</p>
	{:else if schema}
		<section class="min-w-0 space-y-2">
			<h2 class="font-semibold">{m.advanced_data_schema()}</h2>
			<p class="break-all text-sm text-base-content/70">{schema.table} · {schema.stored_timeframe}</p>
			{#if schema.fields.length === 0}
				<p class="text-sm">{m.advanced_data_no_fields()}</p>
			{:else}
					<div class="flex flex-wrap items-center gap-2 text-sm">
						<span>{m.series_export_count({ count: rows.length })} · {inspectedSource} · {inspectedFrame}</span>
						{#if !exportView}
							<button class="btn btn-sm btn-outline" type="button" onclick={exportCSV}>{m.series_export_csv()}</button>
						{/if}
					</div>
					{#if rows.length >= inspectedLimit}<p class="text-sm">{m.series_export_limit({ count: inspectedLimit })}</p>{/if}
				<div class="max-w-full overflow-x-auto">
					<table class="table table-sm">
						<thead><tr><th>{m.advanced_data_field()}</th><th>{m.advanced_data_type()}</th><th>{m.advanced_data_nullability()}</th></tr></thead>
						<tbody>
							{#each schema.fields as field (field.name)}
								<tr><td class="break-all">{field.name}</td><td>{field.type}</td><td>{nullability(field.nullability)}</td></tr>
							{/each}
						</tbody>
					</table>
				</div>
			{/if}
		</section>
		{#if inspectedSID}
			<section class="min-w-0 space-y-2">
				<h2 class="font-semibold">{m.advanced_data_coverage()}</h2>
				{#if inspectedSymbol}<p class="break-all text-sm">{inspectedSymbol} · SID {inspectedSID}</p>{/if}
				{#if coverageError}
					<p class="text-error" role="alert">{m.advanced_data_coverage_error()}</p>
				{:else if coverage?.sparse}
					<p class="text-sm">{m.advanced_data_sparse()}</p>
				{:else if coverage}
					{#if coverage.truncated}<p class="text-sm">{m.advanced_data_truncated()}</p>{/if}
					<div class="max-w-full overflow-x-auto">
						<table class="table table-sm">
							<thead><tr><th>{m.start_time()}</th><th>{m.end_time()}</th><th>{m.status()}</th></tr></thead>
							<tbody>
								{#each coverage.spans as span (span.start_ms)}
									<tr>
										<td class="whitespace-nowrap">{fmtDateStr(span.start_ms, undefined, $displayTimezone)}</td>
										<td class="whitespace-nowrap">{fmtDateStr(span.end_ms, undefined, $displayTimezone)}</td>
										<td>{coverageState(span.state)}</td>
									</tr>
								{/each}
							</tbody>
						</table>
					</div>
				{/if}
			</section>
			<section class="min-w-0 space-y-2">
				<h2 class="font-semibold">{m.advanced_data_values()}</h2>
				{#if valuesError}
					<p class="text-error" role="alert">{m.advanced_data_values_error()}</p>
				{:else if rows.length === 0}
					<p class="text-sm">{m.advanced_data_no_rows()}</p>
				{:else}
					<div class="max-w-full overflow-x-auto">
						<table class="table table-sm">
							<thead><tr><th>{m.start_time()}</th><th>{m.end_time()}</th><th>{m.advanced_data_closed()}</th>
								{#each columns as field (field)}<th>{field}</th>{/each}
							</tr></thead>
							<tbody>
								{#each rows as row (row.time_ms)}
									<tr>
										<td class="whitespace-nowrap">{fmtDateStr(row.time_ms, undefined, $displayTimezone)}</td>
										<td class="whitespace-nowrap">{fmtDateStr(row.end_ms, undefined, $displayTimezone)}</td>
										<td>{row.closed ? m.yes() : m.no()}</td>
										{#each columns as field (field)}
											{@const cell = seriesCell(row.values ?? {}, field)}
											<td class="max-w-80 break-all">{cell.kind === 'missing' ? m.series_missing() : cell.kind === 'null' ? m.series_null() : cell.text}</td>
										{/each}
									</tr>
								{/each}
							</tbody>
						</table>
					</div>
				{/if}
			</section>
		{/if}
	{/if}
</div>
