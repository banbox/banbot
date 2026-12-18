<script lang="ts">
	import { untrack } from 'svelte';
	import * as m from '$lib/paraglide/messages';
	import { displayTimezone } from '$lib/stores/timezone';
	import { fmtDateStrTZ } from '$lib/dateutil';
	import { Trunc } from '$lib/ui';
	import { backtestSignals } from './api';
	import { fillDelays, type SignalQuery, type SignalRecord } from './signals';

	let {
		taskID,
		focus,
		canFocus,
		onAvailability
	}: {
		taskID: string;
		focus: (record: SignalRecord) => void;
		canFocus: (record: SignalRecord) => boolean;
		onAvailability: (available: boolean) => void;
	} = $props();

	let symbol = $state('');
	let timeframe = $state('');
	let withoutOrder = $state(false);
	let query = $state.raw<SignalQuery>();
	let records = $state.raw<SignalRecord[]>([]);
	let cursor = $state<string>();
	let available = $state<boolean>();
	let loading = $state(false);
	let failed = $state(false);
	let request = 0;
	const delays = $derived(fillDelays(records));
	const rows = $derived(
		withoutOrder
			? records.filter((row) => row.kind === 'signal' && !row.order_ids?.some(Boolean))
			: records
	);

	$effect(() => {
		const task_id = taskID;
		untrack(() => reset({ task_id }));
		return () => {
			request++;
		};
	});

	function reset(next: SignalQuery) {
		query = next;
		cursor = undefined;
		available = undefined;
		records = [];
		void load(next);
	}

	function apply(event: SubmitEvent) {
		event.preventDefault();
		reset({
			task_id: taskID,
			symbol: symbol.trim() || undefined,
			timeframe: timeframe.trim() || undefined
		});
	}

	async function load(activeQuery: SignalQuery, after?: string) {
		const current = ++request;
		loading = true;
		failed = false;
		try {
			const page = await backtestSignals(activeQuery, after);
			if (current !== request) return;
			available = page.available;
			onAvailability(page.available);
			records = after ? [...records, ...page.records] : page.records;
			cursor = page.next_cursor || undefined;
		} catch {
			if (current === request) failed = true;
		} finally {
			if (current === request) loading = false;
		}
	}
</script>

<section class="bb-panel" aria-label={m.bt_signal_events()}>
	<div class="bb-panel-head">
		<h2 class="bb-panel-title">
			{m.bt_signal_events()}{#if rows.length}<span class="bb-subtle ml-2 font-normal tabular-nums"
					>{rows.length}{cursor ? '+' : ''}</span
				>{/if}
		</h2>
		{#if available !== false}
			<form class="bb-toolbar" onsubmit={apply}>
				<input
					class="input input-sm w-32"
					placeholder={m.symbol()}
					aria-label={m.symbol()}
					bind:value={symbol}
				/>
				<input
					class="input input-sm w-24"
					placeholder={m.timeframe()}
					aria-label={m.timeframe()}
					bind:value={timeframe}
				/>
				<button type="submit" class="btn btn-sm">{m.query()}</button>
				<label class="inline-flex cursor-pointer items-center gap-1.5 text-xs">
					<input
						type="checkbox"
						class="checkbox checkbox-xs"
						bind:checked={withoutOrder}
					/>{m.bt_signals_without_order()}
				</label>
			</form>
		{/if}
	</div>
	{#if available === false}
		<p class="bb-muted px-4 py-6 text-center text-[0.8125rem]" role="status">
			{m.bt_signals_unavailable()}
		</p>
	{:else if rows.length}
		<div class="bb-scroll-x max-h-80 overflow-auto">
			<table class="table table-xs table-pin-rows">
				<thead
					><tr>
						<th>{m.time()} ({$displayTimezone})</th><th>{m.wp16_event()}</th><th>{m.symbol()}</th>
						<th>{m.strategy()} / {m.account()}</th><th>{m.direction()}</th><th
							>{m.bt_signal_reason()}</th
						>
						<th>{m.status()}</th><th>{m.order_id()}</th><th class="num"
							>{m.price()} / {m.amount()}</th
						>
					</tr></thead
				>
				<tbody>
					{#each rows as row, _i (_i)}
						{@const time = fmtDateStrTZ(row.time_ms, 'YYYY-MM-DD HH:mm:ss.SSS', $displayTimezone)}
						{@const delay = delays.get(row)}
						<tr>
							<td class="whitespace-nowrap">
								{#if canFocus(row)}
									<button
										type="button"
										class="link link-primary"
										title={m.wp16_event_candles()}
										onclick={() => focus(row)}>{time}</button
									>
								{:else}{time}{/if}
							</td>
							<td class="whitespace-nowrap"
								>{row.kind === 'signal'
									? row.action === 'entry'
										? m.wp16_entry_signal()
										: m.wp16_exit_signal()
									: row.action === 'entry'
										? m.wp16_entry_fill()
										: m.wp16_exit_fill()}</td
							>
							<td class="whitespace-nowrap">{row.symbol} · {row.timeframe}</td>
							<td><Trunc text={`${row.strategy} / ${row.account}`} max="14rem" /></td>
							<td class="whitespace-nowrap"
								>{row.direction === 'long'
									? m.long()
									: row.direction === 'short'
										? m.short()
										: m.bt_signal_both()}</td
							>
							<td><Trunc text={row.reason || '-'} max="16rem" /></td>
							<td>
								{#if row.status === 'rejected'}
									<span class="text-error">{m.bt_signal_rejected()}</span>{#if row.rejection}
										· <Trunc text={row.rejection} max="16rem" class="align-bottom" />{/if}
								{:else if row.status === 'accepted'}
									{m.bt_signal_accepted()}
									{#if delay !== undefined}
										· {m.bt_signal_fill_delay({ ms: delay })}
									{:else if !row.order_ids?.some(Boolean) || !cursor}
										· {m.bt_signal_unfilled()}
									{:else}
										· {m.bt_signal_fill_pending()}{/if}
								{:else}-{/if}
							</td>
							<td
								><Trunc
									text={row.order_ids?.filter(Boolean).join(', ') || '-'}
									mono
									max="10rem"
								/></td
							>
							<td class="num"
								>{row.kind === 'fill' ? `${row.price ?? '-'} / ${row.amount ?? '-'}` : '-'}</td
							>
						</tr>
					{/each}
				</tbody>
			</table>
		</div>
	{:else if !cursor && !loading && !failed}
		<p class="bb-muted px-4 py-6 text-center text-[0.8125rem]" role="status">
			{m.bt_signals_empty()}
		</p>
	{/if}
	{#if failed || (query && (cursor || loading))}
		<div
			class="flex flex-wrap items-center gap-2 border-t border-base-300 px-3 py-2 text-[0.8125rem]"
		>
			{#if failed}<p class="text-error" role="alert">{m.bt_signals_failed()}</p>{/if}
			{#if query && (cursor || loading || failed)}
				<button
					type="button"
					class="btn btn-xs btn-ghost"
					disabled={loading}
					onclick={() => query && load(query, cursor)}
				>
					{#if loading}<span class="loading loading-spinner loading-xs" aria-hidden="true"
						></span>{/if}
					{loading ? m.loading() : failed ? m.query() : m.load_more()}
				</button>
			{/if}
		</div>
	{/if}
</section>
