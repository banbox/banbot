<script lang="ts">
	import { onMount, onDestroy } from 'svelte';
	import { page } from '$app/state';
	import { alerts } from '$lib/stores/alerts';
	import { displayTimezone } from '$lib/stores/timezone';
	import { formatInstant, fmtDateStr, parseInputTime } from '$lib/dateutil';
	import type { ApiResult } from '$lib/netio';
	import { seriesCell } from './values';
	import * as m from '$lib/paraglide/messages';

	type Request = (path: string, query?: Record<string, unknown>) => Promise<ApiResult>;
	type SourceStatus = { name: string; timeframe: string; table: string };
	type SeriesField = { name?: string; Name?: string; type?: string; Type?: string };
	type SeriesRow = Record<string, unknown>;

	interface Props {
		request: Request;
		initial?: { sid?: number; tf?: string; start_ms?: number; end_ms?: number };
		onQuery?: (selection: { sid: number; tf: string; start_ms: number; end_ms: number }) => void;
	}

	let { request, initial, onQuery }: Props = $props();
	const stepMS = 60_000;
	const endDefaultMS = Math.floor(Date.now() / stepMS) * stepMS;
	const startDefaultMS = endDefaultMS - 30 * 24 * 60 * 60 * 1000;
	const inputFormat = 'YYYY-MM-DDTHH:mm';
	let source = $state('');
	let sid = $state('');
	let timeFrame = $state('');
	let fields = $state('');
	let startEdit = $state<string>();
	let endEdit = $state<string>();
	let start = $derived(startEdit ?? formatInstant(initial?.start_ms ?? startDefaultMS, inputFormat, $displayTimezone));
	let end = $derived(endEdit ?? formatInstant(initial?.end_ms ?? endDefaultMS, inputFormat, $displayTimezone));
	let limit = $state(100);
	let loading = $state(false);
	let failure = $state('');
	let rows = $state<SeriesRow[]>([]);
	let metadata = $state<SeriesField[]>([]);
	let table = $state('');
	let sourceOptions = $state<SourceStatus[]>([]);
	let active = true;
	let queryVersion = 0;
	onDestroy(() => {
		active = false;
		queryVersion++;
	});

	function rowValues(row: SeriesRow): Record<string, unknown> {
		return (row.Values ?? row.values ?? {}) as Record<string, unknown>;
	}

	function fieldName(field: SeriesField) {
		return field.name ?? field.Name ?? '';
	}

	function fieldType(field: SeriesField) {
		return field.type ?? field.Type ?? '';
	}

	function visibleFields() {
		const configured = metadata.map(fieldName).filter(Boolean);
		if (configured.length > 0) return configured;
		return Array.from(new Set(rows.flatMap((row) => Object.keys(rowValues(row))))).sort();
	}

	function valueText(row: SeriesRow, field: string) {
		const cell = seriesCell(rowValues(row), field);
		if (cell.kind === 'missing') return m.series_missing();
		if (cell.kind === 'null') return m.series_null();
		return cell.text;
	}

	function rowTime(row: SeriesRow, key: 'TimeMS' | 'EndMS') {
		const lower = key === 'TimeMS' ? 'time_ms' : 'end_ms';
		const camel = key === 'TimeMS' ? 'timeMS' : 'endMS';
		return Number(row[key] ?? row[camel] ?? row[lower] ?? 0);
	}

	async function loadSources() {
		const rsp = await request('/kline/data_sources');
		if (active && rsp.code === 200) {
			sourceOptions = rsp.data ?? [];
		}
	}

	async function loadSeries() {
		if (!active) return;
		const targetSID = Number(sid);
		if (!source.trim() || !targetSID || !timeFrame.trim()) {
			alerts.error(m.diag_series_required());
			return;
		}
		const startMS = startEdit === undefined ? initial?.start_ms ?? startDefaultMS : parseInputTime(startEdit);
		const endMS = endEdit === undefined ? initial?.end_ms ?? endDefaultMS : parseInputTime(endEdit);
		if (Number.isNaN(startMS) || Number.isNaN(endMS)) {
			alerts.error(m.invalid_input_time());
			return;
		}
		if (!startMS || !endMS || startMS >= endMS) {
			alerts.error(m.invalid_input_time());
			return;
		}

		loading = true;
		failure = '';
		const version = ++queryVersion;
		const rsp = await request('/kline/series', {
			source: source.trim(),
			sid: targetSID,
			timeframe: timeFrame.trim(),
			fields: fields.trim(),
			start: startMS,
			end: endMS,
			limit: Math.min(Math.max(Number(limit) || 100, 1), 1000)
		});
		if (!active || version !== queryVersion) return;
		loading = false;
		if (rsp.code !== 200) {
			failure = rsp.code === 401 || rsp.code === 403 ? m.diag_permission()
				: /\[no response\]/i.test(rsp.msg || '') || [502, 503, 504].includes(rsp.code)
					? m.diag_offline() : rsp.msg || m.live_operation_failed();
			return;
		}
		rows = rsp.data ?? [];
		metadata = rsp.fields ?? [];
		table = rsp.table ?? '';
		onQuery?.({ sid: targetSID, tf: timeFrame.trim(), start_ms: startMS, end_ms: endMS });
	}

	onMount(async () => {
		source = page.url.searchParams.get('source') ?? (initial?.sid ? 'kline' : source);
		sid = initial?.sid ? String(initial.sid) : page.url.searchParams.get('sid') ?? sid;
		timeFrame =
			initial?.tf ?? page.url.searchParams.get('tf') ?? page.url.searchParams.get('timeframe') ?? timeFrame;
		fields = page.url.searchParams.get('fields') ?? fields;
		await loadSources();
		if (active && source && sid && timeFrame) {
			await loadSeries();
		}
	});
</script>

<div class="flex min-h-0 flex-1 flex-col gap-4 p-4">
	<section class="border-b border-base-300 pb-4">
		<div class="mb-3 flex flex-wrap items-center justify-between gap-2">
			<h1 class="text-base font-semibold">{m.diag_series()}</h1>
			<button
				class="btn btn-sm btn-outline"
				title={m.refresh()}
				onclick={loadSeries}
				disabled={loading}>{m.refresh()}</button
			>
		</div>
		<div class="grid grid-cols-1 gap-2 md:grid-cols-2 xl:grid-cols-4">
			<label class="fieldset">
				<span class="fieldset-legend">{m.diag_source()}</span>
				<input
					class="input input-sm w-full"
					list="series-sources"
					bind:value={source}
					placeholder={m.diag_source()}
				/>
			</label>
			<label class="fieldset">
				<span class="fieldset-legend">{m.diag_symbol_id()}</span>
				<input
					class="input input-sm w-full"
					type="number"
					min="1"
					bind:value={sid}
					placeholder={m.diag_symbol_id()}
				/>
			</label>
			<label class="fieldset">
				<span class="fieldset-legend">{m.timeframe()}</span>
				<input class="input input-sm w-full" bind:value={timeFrame} placeholder="1h" />
			</label>
			<label class="fieldset">
				<span class="fieldset-legend">{m.diag_fields()}</span>
				<input class="input input-sm w-full" bind:value={fields} placeholder={m.all()} />
			</label>
			<label class="fieldset">
				<span class="fieldset-legend">{m.start_time()} ({$displayTimezone})</span>
				<input class="input input-sm w-full" type="datetime-local" bind:value={() => start, (value) => (startEdit = value)} />
			</label>
			<label class="fieldset">
				<span class="fieldset-legend">{m.end_time()} ({$displayTimezone})</span>
				<input class="input input-sm w-full" type="datetime-local" bind:value={() => end, (value) => (endEdit = value)} />
			</label>
			<label class="fieldset">
				<span class="fieldset-legend">{m.diag_row_limit()}</span>
				<input class="input input-sm w-full" type="number" min="1" max="1000" bind:value={limit} />
			</label>
			<div class="flex items-end">
				<button class="btn btn-sm btn-primary w-full" onclick={loadSeries} disabled={loading}
					>{loading ? m.loading() : m.query()}</button
				>
			</div>
		</div>
		<datalist id="series-sources">
			<option value="kline"></option>
			{#each sourceOptions as item (`${item.name}:${item.timeframe}`)}
				<option value={item.name}>{item.name} ({item.timeframe})</option>
			{/each}
		</datalist>
	</section>

	<section class="flex min-h-0 flex-1 flex-col gap-3">
		<div class="flex flex-wrap items-center gap-2 text-sm text-base-content/70">
			{#if table}<span class="break-all">{table}</span>{/if}
			{#each metadata as field (fieldName(field))}
				<span class="badge badge-sm badge-outline"
					>{fieldName(field)}{fieldType(field) ? ` (${fieldType(field)})` : ''}</span
				>
			{/each}
		</div>
		<div class="min-h-0 overflow-auto border border-base-300">
			<table class="table table-sm table-pin-rows">
				<thead>
					<tr>
						<th>{m.start_time()}</th>
						<th>{m.end_time()}</th>
						<th>{m.closed()}</th>
						{#each visibleFields() as field (field)}
							<th>{field}</th>
						{/each}
					</tr>
				</thead>
				<tbody>
					{#if loading || failure || rows.length === 0}
						<tr
							><td colspan={3 + visibleFields().length} class="text-base-content/60"
								>{#if loading}<span role="status">{m.loading()}</span>
								{:else if failure}<span role="alert" class="text-error">{failure}</span>
								{:else}{m.no_data()}{/if}</td
							></tr
						>
					{:else}
						{#each rows as row (row)}
							<tr>
								<td class="whitespace-nowrap">{fmtDateStr(rowTime(row, 'TimeMS'), undefined, $displayTimezone)}</td>
								<td class="whitespace-nowrap">{fmtDateStr(rowTime(row, 'EndMS'), undefined, $displayTimezone)}</td>
								<td>{(row.Closed ?? row.closed) ? m.yes() : m.no()}</td>
								{#each visibleFields() as field (field)}
									<td class="max-w-80 break-all" title={seriesCell(rowValues(row), field).kind}
										>{valueText(row, field)}</td
									>
								{/each}
							</tr>
						{/each}
					{/if}
				</tbody>
			</table>
		</div>
	</section>
</div>
