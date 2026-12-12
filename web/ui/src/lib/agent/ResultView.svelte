<script lang="ts">
	// Renders the display result protocol of a tool result: tables, a symbol list
	// (PickList) and buttons that draw markers/overlays/series on the chart.
	// Display only: nothing here can place or change orders.
	import Icon from '$lib/Icon.svelte';
	import PickList from '$lib/kline/PickList.svelte';
	import * as m from '$lib/paraglide/messages.js';
	import { hasChartContent, type ResultView, type SymbolRow } from './result';
	import { runUICmd } from './uibus';

	let { view, live, chart = true }: { view: ResultView; live: boolean; chart?: boolean } = $props();
	let note = $state('');

	async function show() {
		const outcome = await runUICmd(
			{
				id: 'local',
				op: 'addOverlay',
				args: { markers: view.markers, overlays: view.overlays, series: view.series }
			},
			{ live }
		);
		note = outcome.applied
			? m.sc_applied({ detail: outcome.detail ?? '' })
			: m.sc_not_applied({ reason: outcome.reason ?? '' });
	}

	async function clear() {
		const outcome = await runUICmd({ id: 'local', op: 'clear' }, { live });
		note = outcome.applied
			? m.sc_applied({ detail: '' })
			: m.sc_not_applied({ reason: outcome.reason ?? '' });
	}

	async function open(row: SymbolRow) {
		const outcome = await runUICmd(
			{
				id: 'local',
				op: 'navigate',
				args: { symbol: row.ticker, exchange: row.exchange, market: row.market }
			},
			{ live }
		);
		note = outcome.applied
			? m.sc_applied({ detail: outcome.detail ?? row.ticker })
			: m.sc_not_applied({ reason: outcome.reason ?? '' });
	}
</script>

<div class="space-y-2 border-t border-base-300 px-2.5 py-2 text-xs">
	{#if chart && hasChartContent(view)}
		<div class="flex flex-wrap items-center gap-2">
			<button type="button" class="btn btn-xs btn-primary" onclick={show}>
				<Icon name="chart-bar" class="size-3.5" />{m.sc_show_on_chart()}
			</button>
			<button type="button" class="btn btn-xs btn-ghost" onclick={clear}
				>{m.sc_clear_chart()}</button
			>
			<span class="bb-subtle"
				>{view.markers.length + view.overlays.length + view.series.length}</span
			>
		</div>
	{/if}
	{#each view.tables as table, _i (_i)}
		<div class="overflow-x-auto">
			{#if table.title}<p class="mb-1 font-medium">{table.title}</p>{/if}
			<table class="table table-xs">
				<thead
					><tr
						>{#each table.columns as column, _i (_i)}<th>{column}</th>{/each}</tr
					></thead
				>
				<tbody>
					{#each table.rows as row, _i (_i)}
						<tr
							>{#each row as value, _i (_i)}<td class="wrap-anywhere">{value}</td>{/each}</tr
						>
					{/each}
				</tbody>
			</table>
			{#if table.more}<p class="bb-subtle mt-1">{m.sc_table_more({ count: table.more })}</p>{/if}
		</div>
	{/each}
	{#if view.symbols.length && chart}
		<details>
			<summary class="cursor-pointer font-medium"
				>{m.sc_symbols({ count: view.symbols.length })}</summary
			>
			<div class="mt-1 rounded-md border border-base-300">
				<PickList
					items={view.symbols}
					key={(s) => `${s.exchange}/${s.market}/${s.ticker}`}
					filter={(s, kw) => s.ticker.toLowerCase().includes(kw)}
					pick={open}
					limit={50}
					placeholder={m.kline_search_symbol()}
				>
					{#snippet row(symbol)}
						<span class="min-w-0 flex-1 truncate">{symbol.ticker}</span>
						{#if symbol.score !== undefined}<span class="shrink-0 tabular-nums bb-subtle"
								>{symbol.score}</span
							>{/if}
						<span class="shrink-0 bb-subtle"
							>{[symbol.exchange, symbol.market].filter(Boolean).join(' · ')}</span
						>
					{/snippet}
				</PickList>
			</div>
		</details>
	{/if}
	{#if view.symbols.length && !chart}
		<p class="wrap-anywhere">{view.symbols.map((s) => s.ticker).join(', ')}</p>
	{/if}
	{#if note}<p role="status" class="bb-muted wrap-anywhere">{note}</p>{/if}
</div>
