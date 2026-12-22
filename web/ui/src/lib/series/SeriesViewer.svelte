<script lang="ts">
	import { onMount, onDestroy, type Snippet } from 'svelte';
	import { page } from '$app/state';
	import { alerts } from '$lib/stores/alerts';
	import { displayTimezone } from '$lib/stores/timezone';
	import { formatInstant, fmtTime, parseInputTime } from '$lib/dateutil';
	import type { ApiResult } from '$lib/netio';
	import { seriesCell } from './values';
	import * as m from '$lib/paraglide/messages';
	import Icon from '$lib/Icon.svelte';
	import { PageHeader, Panel, EmptyState, DateTimeInput, Skeleton } from '$lib/ui';

	type Request = (path: string, query?: Record<string, unknown>) => Promise<ApiResult>;
	type SourceStatus = { name: string; timeframe: string; table: string };
	type SeriesField = { name?: string; Name?: string; type?: string; Type?: string };
	type SeriesRow = Record<string, unknown>;

	interface Props {
		request: Request;
		initial?: { sid?: number; tf?: string; start_ms?: number; end_ms?: number };
		onQuery?: (selection: { sid: number; tf: string; start_ms: number; end_ms: number }) => void;
		/** 渲染在页面标题下方的内容，例如关联诊断链接 */
		below?: Snippet;
		/** 可选品种列表：提供后「品种」输入可按名称选择并自动填入 SID */
		symbols?: { symbol: string; sid: number }[];
	}

	let { request, initial, onQuery, below, symbols = [] }: Props = $props();
	const stepMS = 60_000;
	const endDefaultMS = Math.floor(Date.now() / stepMS) * stepMS;
	const startDefaultMS = endDefaultMS - 30 * 24 * 60 * 60 * 1000;
	const inputFormat = 'YYYY-MM-DDTHH:mm';
	let source = $state('');
	let sid = $state('');
	let symbolText = $state('');
	function pickSymbol() {
		const hit = symbols.find((item) => item.symbol === symbolText.trim());
		if (hit) sid = String(hit.sid);
	}
	// a linked/typed SID shows its symbol name once the list is known
	$effect(() => {
		if (symbolText || !sid || !symbols.length) return;
		const hit = symbols.find((item) => String(item.sid) === sid);
		if (hit) symbolText = hit.symbol;
	});
	let timeFrame = $state('');
	let fields = $state('');
	let startEdit = $state<string>();
	let endEdit = $state<string>();
	let start = $derived(
		startEdit ?? formatInstant(initial?.start_ms ?? startDefaultMS, inputFormat, $displayTimezone)
	);
	let end = $derived(
		endEdit ?? formatInstant(initial?.end_ms ?? endDefaultMS, inputFormat, $displayTimezone)
	);
	let limit = $state(100);
	let loading = $state(false);
	let failure = $state('');
	let queried = $state(false);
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

	// 仅用于对齐：一列里已载入的非空值全是数字时右对齐，不改变任何取值
	function numericFields(names: string[]) {
		// eslint-disable-next-line svelte/prefer-svelte-reactivity -- local scratch set, not reactive state
		const result = new Set<string>();
		for (const field of names) {
			let numeric = false;
			for (const row of rows) {
				const kind = seriesCell(rowValues(row), field).kind;
				if (kind === 'missing' || kind === 'null') continue;
				numeric = kind === 'number' || kind === 'bigint';
				if (!numeric) break;
			}
			if (numeric) result.add(field);
		}
		return result;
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
		const startMS =
			startEdit === undefined ? (initial?.start_ms ?? startDefaultMS) : parseInputTime(startEdit);
		const endMS =
			endEdit === undefined ? (initial?.end_ms ?? endDefaultMS) : parseInputTime(endEdit);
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
			// the previous query's table and columns do not describe this one
			rows = [];
			metadata = [];
			table = '';
			failure =
				rsp.code === 401 || rsp.code === 403
					? m.diag_permission()
					: /\[no response\]/i.test(rsp.msg || '') || [502, 503, 504].includes(rsp.code)
						? m.diag_offline()
						: rsp.msg || m.live_operation_failed();
			return;
		}
		queried = true;
		rows = rsp.data ?? [];
		metadata = rsp.fields ?? [];
		table = rsp.table ?? '';
		onQuery?.({ sid: targetSID, tf: timeFrame.trim(), start_ms: startMS, end_ms: endMS });
	}

	onMount(async () => {
		source = page.url.searchParams.get('source') ?? (initial?.sid ? 'kline' : source);
		sid = initial?.sid ? String(initial.sid) : (page.url.searchParams.get('sid') ?? sid);
		timeFrame =
			initial?.tf ??
			page.url.searchParams.get('tf') ??
			page.url.searchParams.get('timeframe') ??
			timeFrame;
		fields = page.url.searchParams.get('fields') ?? fields;
		await loadSources();
		if (active && source && sid && timeFrame) {
			await loadSeries();
		}
	});
</script>

<div class="bb-page min-h-0 min-w-0 flex-1">
	<PageHeader title={m.diag_series()}>
		{#snippet actions()}
			<button
				class="btn btn-sm btn-ghost"
				title={m.refresh()}
				onclick={loadSeries}
				disabled={loading}
			>
				<Icon name="refresh" class="size-4" />{m.refresh()}
			</button>
		{/snippet}
		{#if below}{@render below()}{/if}
	</PageHeader>

	<Panel>
		<div class="grid min-w-0 gap-x-4 gap-y-3 sm:grid-cols-2 xl:grid-cols-4">
			<label class="flex min-w-0 flex-col gap-1 text-[0.8125rem]">
				<span class="bb-muted">{m.diag_source()}</span>
				<input
					class="input input-sm w-full"
					list="series-sources"
					bind:value={source}
					placeholder="kline"
				/>
			</label>
			{#if symbols.length}
				<label class="flex min-w-0 flex-col gap-1 text-[0.8125rem]">
					<span class="bb-muted">{m.kline_group_symbol()}</span>
					<input
						class="input input-sm w-full"
						list="series-symbols"
						bind:value={symbolText}
						oninput={pickSymbol}
						placeholder={m.series_symbol_ph()}
					/>
				</label>
			{/if}
			<label class="flex min-w-0 flex-col gap-1 text-[0.8125rem]">
				<span class="bb-muted">{m.diag_symbol_id()}</span>
				<input
					class="input input-sm w-full"
					type="number"
					min="1"
					bind:value={sid}
					placeholder={m.diag_symbol_id()}
				/>
			</label>
			<label class="flex min-w-0 flex-col gap-1 text-[0.8125rem]">
				<span class="bb-muted">{m.timeframe()}</span>
				<input class="input input-sm w-full" bind:value={timeFrame} placeholder="1h" />
			</label>
			<label class="flex min-w-0 flex-col gap-1 text-[0.8125rem]">
				<span class="bb-muted">{m.diag_fields()}</span>
				<input
					class="input input-sm w-full"
					bind:value={fields}
					placeholder={m.series_fields_ph()}
					title={m.series_fields_ph()}
				/>
			</label>
			<label class="flex min-w-0 flex-col gap-1 text-[0.8125rem]">
				<span class="bb-muted">{m.start_time()} ({$displayTimezone})</span>
				<DateTimeInput
					class="input input-sm w-full"
					bind:value={() => start, (value) => (startEdit = value)}
				/>
			</label>
			<label class="flex min-w-0 flex-col gap-1 text-[0.8125rem]">
				<span class="bb-muted">{m.end_time()} ({$displayTimezone})</span>
				<DateTimeInput
					class="input input-sm w-full"
					bind:value={() => end, (value) => (endEdit = value)}
				/>
			</label>
			<label class="flex min-w-0 flex-col gap-1 text-[0.8125rem]">
				<span class="bb-muted"
					>{m.diag_row_limit()} <span class="bb-subtle">({m.series_limit_max()})</span></span
				>
				<input class="input input-sm w-full" type="number" min="1" max="1000" bind:value={limit} />
			</label>
			<div class="flex items-end justify-end sm:col-span-2 xl:col-span-1">
				<button class="btn btn-sm btn-primary" onclick={loadSeries} disabled={loading}>
					{#if loading}<span class="loading loading-spinner loading-xs"></span>{/if}{loading
						? m.loading()
						: m.query()}
				</button>
			</div>
		</div>
		<datalist id="series-symbols">
			{#each symbols as item (item.sid)}
				<option value={item.symbol} label={String(item.sid)}></option>
			{/each}
		</datalist>
		<datalist id="series-sources">
			<option value="kline"></option>
			{#each sourceOptions as item (`${item.name}:${item.timeframe}`)}
				<option value={item.name}>{item.name} ({item.timeframe})</option>
			{/each}
		</datalist>
	</Panel>

	<section class="bb-panel flex min-h-0 flex-col">
		{#if table || metadata.length}
			<div class="flex flex-wrap items-center gap-2 border-b border-base-300 px-4 py-2 text-xs">
				{#if table}<span class="bb-muted break-all" title={table}>{table}</span>{/if}
				{#each metadata as field (fieldName(field))}
					<span class="badge badge-sm badge-soft"
						>{fieldName(field)}{fieldType(field) ? ` (${fieldType(field)})` : ''}</span
					>
				{/each}
				{#if rows.length}<span class="bb-subtle ml-auto tabular-nums"
						>{m.series_rows({ n: rows.length })}</span
					>{/if}
			</div>
		{/if}
		{#if loading}
			<div class="p-4"><Skeleton lines={4} /></div>
		{:else if failure}
			<EmptyState tone="error" title={failure}>
				<button class="btn btn-sm" onclick={loadSeries}>{m.refresh()}</button>
			</EmptyState>
		{:else if rows.length === 0}
			<EmptyState icon="table" title={queried ? m.no_data() : m.series_viewer_idle()} />
		{:else}
			{@const names = visibleFields()}
			{@const numeric = numericFields(names)}
			<div class="bb-scroll-x min-h-0 overflow-x-auto">
				<table class="table table-sm table-pin-rows">
					<thead>
						<tr>
							<th>{m.start_time()}</th>
							<th>{m.end_time()}</th>
							<th>{m.series_col_closed()}</th>
							{#each names as field (field)}
								<th class:num={numeric.has(field)}>{field}</th>
							{/each}
						</tr>
					</thead>
					<tbody>
						{#each rows as row (row)}
							<tr>
								<td class="whitespace-nowrap"
									>{fmtTime(rowTime(row, 'TimeMS'), $displayTimezone)}</td
								>
								<td class="whitespace-nowrap">{fmtTime(rowTime(row, 'EndMS'), $displayTimezone)}</td
								>
								<td class="bb-subtle text-xs">{(row.Closed ?? row.closed) ? m.yes() : m.no()}</td>
								{#each names as field (field)}
									{@const kind = seriesCell(rowValues(row), field).kind}
									{#if kind === 'missing' || kind === 'null'}
										<td class="bb-subtle text-xs" class:num={numeric.has(field)} title={kind}
											>{valueText(row, field)}</td
										>
									{:else if numeric.has(field)}
										<td class="num" title={kind}>{valueText(row, field)}</td>
									{:else}
										<td title={valueText(row, field)}
											><div class="max-w-72 truncate">{valueText(row, field)}</div></td
										>
									{/if}
								{/each}
							</tr>
						{/each}
					</tbody>
				</table>
			</div>
		{/if}
	</section>
</div>
