<script module lang="ts">
	import { registerIndicator } from 'klinecharts';

	const indicatorName = 'BacktestSeriesValues';
	registerIndicator<{ value?: number }, unknown, Record<number, number>>({
		name: indicatorName,
		precision: 6,
		figures: [{ key: 'value', type: 'circle' }],
		calc: (bars, indicator) =>
			bars.map(({ timestamp }) => ({
				value: indicator.extendData?.[timestamp]
			}))
	});
</script>

<script lang="ts">
	import type { SignalChartWindow } from '$lib/backtest/SignalLayers.svelte';
	import { fmtDateStr } from '$lib/dateutil';
	import { getApi } from '$lib/netio';
	import Icon from '$lib/Icon.svelte';
	import * as m from '$lib/paraglide/messages';
	import { seriesCell } from '$lib/series/values';
	import { displayTimezone } from '$lib/stores/timezone';
	import { alignOverlaySeries, readOverlaySeries } from './series-overlay';

	let { window, sid }: { window: SignalChartWindow | null; sid?: number } = $props();

	type Source = { name: string; timeframe: string };
	let open = $state(false);
	let source = $state('kline');
	let extensions = $state('');
	let sources = $state<Source[]>([]);
	let catalogLoading = $state(false);
	let catalogFailed = $state(false);
	let query = $state.raw<{ source: string; timeframe: string; fields: string }>();
	let result = $state.raw<Awaited<ReturnType<typeof readOverlaySeries>>>();
	let field = $state('');
	let loading = $state(false);
	let failed = $state(false);
	let inspectPage = $state(0);
	const inspectPageSize = 25;

	const aligned = $derived(
		window && result && field
			? alignOverlaySeries(window.bars, window.step, result.rows, field)
			: null
	);

	$effect(() => {
		if (!open) return;
		let active = true;
		catalogLoading = true;
		catalogFailed = false;
		void getApi('/kline/data_sources').then((rsp) => {
			if (!active) return;
			catalogLoading = false;
			catalogFailed = rsp.code !== 200;
			if (!catalogFailed)
				sources = (rsp.data ?? []).filter((item: Source) => item.name !== 'kline');
		});
		return () => {
			active = false;
			catalogLoading = false;
		};
	});

	function submit(event: SubmitEvent) {
		event.preventDefault();
		query = {
			source,
			timeframe: sources.find((item) => item.name === source)?.timeframe ?? '',
			fields: source === 'kline' ? extensions.trim() : ''
		};
	}

	$effect(() => {
		const current = window;
		const targetSID = sid;
		const requested = query;
		result = undefined;
		failed = loading = false;
		inspectPage = 0;
		const first = current?.bars[0];
		const last = current?.bars.at(-1);
		if (!current || !first || !last || current.step <= 0 || !targetSID || !requested) return;

		const end = last.timestamp + current.step;
		const timeframe = requested.source === 'kline' ? current.timeframe : requested.timeframe;
		const start = first.timestamp;
		let active = true;
		loading = true;
		void load(requested, targetSID);
		return () => {
			active = false;
		};

		async function load(requested: NonNullable<typeof query>, targetSID: number) {
			try {
				const next = await readOverlaySeries(
					async (pageStart, limit) => {
						const rsp = await getApi('/kline/series', {
							source: requested.source,
							timeframe,
							fields: requested.fields,
							sid: targetSID,
							start: pageStart,
							end,
							limit
						});
						if (rsp.code !== 200) throw new Error(rsp.msg);
						return { data: rsp.data, fields: rsp.fields };
					},
					start,
					end,
					() => active
				);
				if (!active || !next) return;
				field = next.fields.includes(field) ? field : (next.fields[0] ?? '');
				result = next;
			} catch {
				if (active) failed = true;
			} finally {
				if (active) loading = false;
			}
		}
	});

	$effect(() => {
		const chart = window?.chart;
		if (!chart || !aligned?.values.size) return;
		const id = chart.createIndicator(
			{
				name: indicatorName,
				shortName: field,
				extendData: Object.fromEntries(aligned.values)
			},
			false,
			{ height: 86, minHeight: 64 }
		);
		if (id)
			return () => {
				chart.removeIndicator({ id });
			};
	});
</script>

<details class="min-w-0 shrink-0 text-[0.8125rem]" bind:open>
	<summary class="cursor-pointer py-1 font-medium"
		>{m.bt_series_overlay()}
		<span class="bb-subtle ml-2 text-xs font-normal">{m.bt_series_overlay_hint()}</span></summary
	>
	{#if !window}
		<p class="bb-muted pb-1" role="status">{m.bt_series_waiting()}</p>
	{:else if !sid}
		<p class="bb-muted pb-1" role="status">{m.bt_series_unavailable()}</p>
	{:else if open}
		<form class="flex flex-wrap items-end gap-2 py-1" onsubmit={submit}>
			<label class="flex min-w-0 w-44 max-w-full flex-col gap-1">
				<span class="bb-muted text-xs">{m.bt_series_source()}</span>
				<select
					class="select select-sm w-full"
					bind:value={source}
					onchange={() => {
						query = undefined;
					}}
				>
					<option value="kline">K-line</option>
					{#each sources as item (item.name)}
						<option value={item.name}>{item.name} · {item.timeframe}</option>
					{/each}
				</select>
			</label>
			{#if source === 'kline'}
				<label class="flex min-w-0 w-56 max-w-full flex-col gap-1">
					<span class="bb-muted text-xs">{m.bt_series_kline_fields()}</span>
					<input class="input input-sm w-full" bind:value={extensions} required />
				</label>
			{/if}
			<button class="btn btn-sm" disabled={loading || (source === 'kline' && !extensions.trim())}
				>{m.query()}</button
			>
			{#if query}
				<button
					class="btn btn-sm btn-ghost"
					type="button"
					onclick={() => {
						query = undefined;
					}}>{m.reset()}</button
				>
			{/if}
		</form>
		{#if catalogLoading || loading}
			<p class="bb-muted flex items-center gap-2" role="status">
				<span class="loading loading-spinner loading-xs" aria-hidden="true"></span>{m.loading()}
			</p>
		{/if}
		{#if catalogFailed || failed}<p class="text-error" role="alert">{m.bt_series_failed()}</p>{/if}
		{#if result?.limited}
			<p class="text-warning" role="status">{m.bt_series_limit()}</p>
		{:else if result && !result.rows.length}
			<p class="bb-muted" role="status">{m.bt_series_empty()}</p>
		{:else if result && aligned}
			<div class="flex flex-wrap items-end gap-2">
				<label class="flex min-w-0 w-44 max-w-full flex-col gap-1">
					<span class="bb-muted text-xs">{m.bt_series_field()}</span>
					<select
						class="select select-sm w-full"
						bind:value={field}
						onchange={() => {
							inspectPage = 0;
						}}
					>
						{#each result.fields as name (name)}<option value={name}>{name}</option>{/each}
					</select>
				</label>
				{#if !aligned.values.size}<p class="bb-muted" role="status">{m.bt_series_no_plot()}</p>{/if}
			</div>
			<details>
				<summary class="cursor-pointer py-1">{m.bt_series_inspect()}</summary>
				<div class="max-h-40 overflow-auto rounded border border-base-300">
					<table class="table table-xs table-pin-rows table-fixed w-full">
						<thead
							><tr><th>{m.time()} ({$displayTimezone})</th><th class="break-all">{field}</th></tr
							></thead
						>
						<tbody>
							{#each aligned.inspection.slice(inspectPage * inspectPageSize, (inspectPage + 1) * inspectPageSize) as row (row.TimeMS)}
								{@const cell = seriesCell(row.Values ?? {}, field)}
								<tr>
									<td>{fmtDateStr(row.TimeMS, 'YYYY-MM-DD HH:mm:ss.SSS', $displayTimezone)}</td>
									<td class="break-all font-mono">
										{#if cell.kind === 'missing'}<span class="bb-subtle">{m.series_missing()}</span>
										{:else if cell.kind === 'null'}<span class="bb-subtle">{m.series_null()}</span>
										{:else}<span class="bb-subtle text-xs">{cell.kind}</span>
											<code>{cell.text}</code>{/if}
									</td>
								</tr>
							{/each}
						</tbody>
					</table>
				</div>
				{#if aligned.inspection.length > inspectPageSize}
					<div class="flex items-center gap-2 py-1">
						<button
							class="btn btn-xs btn-ghost btn-square"
							type="button"
							aria-label={m.prev_page()}
							disabled={inspectPage === 0}
							onclick={() => inspectPage--}
							><Icon name="chevron-right" class="size-3.5 rotate-180" /></button
						>
						<span class="bb-muted text-xs tabular-nums"
							>{inspectPage + 1} / {Math.ceil(aligned.inspection.length / inspectPageSize)}</span
						>
						<button
							class="btn btn-xs btn-ghost btn-square"
							type="button"
							aria-label={m.next_page()}
							disabled={(inspectPage + 1) * inspectPageSize >= aligned.inspection.length}
							onclick={() => inspectPage++}><Icon name="chevron-right" class="size-3.5" /></button
						>
					</div>
				{/if}
			</details>
		{/if}
	{/if}
</details>
