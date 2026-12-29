<script lang="ts">
	/**
	 * K 线画布的文字替代：读屏可达的摘要（随数据更新，但不是 live region，不会逐笔播报；
	 * 只在换品种/周期/打开文件载入后礼貌提示一次）和「以表格查看」最近 K 线。
	 */
	import { onMount } from 'svelte';
	import type { Chart, KLineData, Nullable } from 'klinecharts';
	import Modal from './Modal.svelte';
	import { fmtNum, fmtPct } from '../format';
	import { fmtTime } from '../dateutil';
	import { displayTimezone } from '$lib/stores/timezone';
	import * as m from '$lib/paraglide/messages';

	const TABLE_BARS = 200;

	let {
		chart,
		symbol,
		period,
		id,
		show = $bindable(false)
	}: {
		chart: Nullable<Chart>;
		/** what the bars on the canvas belong to, which may lag behind the current selection */
		symbol: string;
		period: string;
		id: string;
		show?: boolean;
	} = $props();

	type Seen = { from: number; to: number; count: number; last: KLineData; prev?: KLineData };
	let seen = $state.raw<Seen>();
	let rows = $state.raw<{ bar: KLineData; change?: number }[]>([]);
	let signature = '';

	const num = (value?: number) => fmtNum(value, { digits: 8 });
	const time = (ms: number) => fmtTime(ms, $displayTimezone);
	const ratio = (bar: KLineData, prev?: KLineData) =>
		prev?.close ? bar.close / prev.close - 1 : undefined;

	// klinecharts reports no data events: live bars, history pages and opened files are read back
	function read() {
		const list = chart?.getDataList() ?? [];
		const last = list[list.length - 1];
		if (!chart || !last) {
			signature = '';
			seen = undefined;
			return;
		}
		const range = chart.getVisibleRange();
		const from = list[Math.max(0, Math.min(list.length - 1, range.from))].timestamp;
		const to = list[Math.max(0, Math.min(list.length, range.to) - 1)].timestamp;
		const next = [from, to, list.length, ...Object.values(last)].join();
		if (next === signature) return;
		signature = next;
		seen = { from, to, count: list.length, last: { ...last }, prev: list[list.length - 2] };
	}

	onMount(() => {
		const timer = setInterval(read, 1000);
		return () => clearInterval(timer);
	});

	const summary = $derived.by(() => {
		if (!seen) return m.a11y2_chart_empty({ symbol, period });
		const { last, prev } = seen;
		const change = prev ? last.close - prev.close : undefined;
		return m.a11y2_chart_summary({
			symbol,
			period,
			from: time(seen.from),
			to: time(seen.to),
			count: seen.count,
			time: time(last.timestamp),
			open: num(last.open),
			high: num(last.high),
			low: num(last.low),
			close: num(last.close),
			volume: num(last.volume),
			change: fmtNum(change, { digits: 8, sign: true }),
			pct: fmtPct(ratio(last, prev), 2, { sign: true })
		});
	});

	// the table is a snapshot taken when it opens, so rows do not move while being read
	$effect(() => {
		if (!show) return;
		const list = chart?.getDataList() ?? [];
		const start = Math.max(0, list.length - TABLE_BARS);
		rows = list
			.slice(start)
			.map((bar, i) => ({ bar: { ...bar }, change: ratio(bar, list[start + i - 1]) }))
			.reverse();
	});
</script>

<p {id} class="sr-only">{summary}</p>
<p class="sr-only" role="status">
	{seen ? m.a11y2_chart_loaded({ symbol, period }) : ''}
</p>

<Modal title={m.a11y2_chart_table_title({ symbol, period })} bind:show width={820} buttons={[]}>
	<table class="table table-xs table-pin-rows">
		<caption class="sr-only">{m.a11y2_chart_table_caption({ count: rows.length })}</caption>
		<thead>
			<tr>
				<th scope="col">{m.a11y2_col_time()}</th>
				<th scope="col" class="num">{m.a11y2_col_open()}</th>
				<th scope="col" class="num">{m.a11y2_col_high()}</th>
				<th scope="col" class="num">{m.a11y2_col_low()}</th>
				<th scope="col" class="num">{m.a11y2_col_close()}</th>
				<th scope="col" class="num">{m.a11y2_col_change()}</th>
				<th scope="col" class="num">{m.a11y2_col_volume()}</th>
			</tr>
		</thead>
		<tbody>
			{#each rows as { bar, change } (bar.timestamp)}
				<tr>
					<th scope="row" class="whitespace-nowrap font-normal tabular-nums"
						>{time(bar.timestamp)}</th
					>
					<td class="num">{num(bar.open)}</td>
					<td class="num">{num(bar.high)}</td>
					<td class="num">{num(bar.low)}</td>
					<td class="num">{num(bar.close)}</td>
					<td class="num">{fmtPct(change, 2, { sign: true })}</td>
					<td class="num">{num(bar.volume)}</td>
				</tr>
			{/each}
		</tbody>
	</table>
</Modal>
