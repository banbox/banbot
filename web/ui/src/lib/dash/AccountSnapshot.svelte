<script lang="ts">
	import * as m from '$lib/paraglide/messages.js';
	import { fmtAmount } from '$lib/common';
	import { EmptyState, Notice, Panel } from '$lib/ui';
	import {
		baseTotal,
		factsText,
		holdings,
		type AccountSnapshot,
		type HoldingRow
	} from './account-snapshot';

	let {
		snapshot,
		refresh
	}: {
		snapshot: AccountSnapshot;
		/** Optional refresh button of real accounts (venue balance). */
		refresh?: () => void;
	} = $props();

	const total = $derived(baseTotal(snapshot));
	const rows = $derived(holdings(snapshot));
	// Today / yesterday / sellable are only known when the ledger tracks them
	const buckets = $derived(snapshot.buckets_known);
	const bucket = (value: number) => (buckets ? fmtAmount(value) : '-');

	// the base-currency unrealized column is redundant when every position is already in the base currency
	const showBase = $derived(rows.some((row) => row.position.currency !== snapshot.base));
	// buckets (sellable / today / yesterday) only matter for T+1 ledgers; explain them in the panel hint
	const bucketsNote = $derived(
		!buckets
			? m.mm_buckets_unknown()
			: rows.some((row) => row.position.buckets_assumed)
				? m.mm_buckets_assumed()
				: undefined
	);

	function symbolOf(row: HoldingRow): string {
		return row.position.symbol || row.facts?.symbol || row.position.instrument;
	}
</script>

<Panel title={m.mm_cash_title()} flush>
	{#snippet actions()}
		{#if total.value == null && total.missing.length}
			<span class="badge badge-soft badge-warning badge-sm"
				>{m.mm_total_unavailable({ currencies: total.missing.join(', ') })}</span
			>
		{/if}
		{#if refresh}
			<button type="button" class="btn btn-ghost btn-xs" onclick={refresh}>{m.refresh()}</button>
		{/if}
	{/snippet}
	{#if snapshot.cash.length}
		<div class="overflow-x-auto">
			<table class="table table-sm">
				<thead>
					<tr>
						<th>{m.mm_col_currency()}</th>
						<th class="num" title={m.mm_col_cash_hint()}>{m.mm_col_cash()}</th>
						<th class="num">{m.wallet_upol()}</th>
						<th class="num" title={m.mm_col_available_hint()}>{m.mm_col_available()}</th>
						<th class="num">{m.mm_col_frozen()}</th>
						<th class="num">{m.mm_col_unsettled()}</th>
						<th class="num">{m.mm_col_receivable()}</th>
						<th class="num">{m.mm_col_base_value({ base: snapshot.base })}</th>
					</tr>
				</thead>
				<tbody>
					{#each snapshot.cash as cash (cash.currency)}
						<tr>
							<td class="font-medium">{cash.currency}</td>
							<td class="num">{fmtAmount(cash.total)}</td>
							<td
								class="num"
								class:up={(cash.unrealized ?? 0) > 0}
								class:down={(cash.unrealized ?? 0) < 0}
								>{cash.unrealized == null ? '-' : fmtAmount(cash.unrealized, 4)}</td
							>
							<td class="num">{fmtAmount(cash.free - (cash.margin ?? 0))}</td>
							<td class="num">{fmtAmount(cash.frozen)}</td>
							<td class="num">{fmtAmount(cash.unsettled)}</td>
							<td class="num">{fmtAmount(cash.receivable)}</td>
							<td class="num">
								{#if cash.total_base != null}
									{fmtAmount(cash.total_base, 2, 2)}
								{:else}
									<span class="badge badge-soft badge-warning badge-sm"
										>{m.mm_rate_unavailable()}</span
									>
								{/if}
							</td>
						</tr>
					{/each}
				</tbody>
			</table>
		</div>
	{:else}
		<EmptyState title={m.no_data()} />
	{/if}
</Panel>

<Panel title={m.mm_positions_title()} count={rows.length} hint={bucketsNote} flush>
	{#if !snapshot.positions_available}
		<p class="px-4 py-3 text-[0.8125rem] bb-muted">{m.mm_positions_not_available()}</p>
	{:else if !rows.length}
		<EmptyState title={m.mm_no_positions()} />
	{:else}
		<div class="overflow-x-auto">
			<table class="table table-sm">
				<thead>
					<tr>
						<th>{m.mm_col_instrument()}</th>
						<th class="max-md:hidden">{m.mm_col_type()}</th>
						<th>{m.mm_col_direction()}</th>
						<th class="num">{m.mm_col_qty()}</th>
						{#if buckets}
							<th class="num">{m.mm_col_sellable()}</th>
							<th class="num">{m.mm_col_today()}</th>
							<th class="num">{m.mm_col_yesterday()}</th>
						{/if}
						<th class="num">{m.mm_col_avg_cost()}</th>
						<th class="num">{m.mm_col_mark()}</th>
						<th class="num">{m.mm_col_unreal()}</th>
						{#if showBase}<th class="num">{m.mm_col_unreal_base({ base: snapshot.base })}</th>{/if}
					</tr>
				</thead>
				<tbody>
					{#each rows as row (row.key)}
						<tr>
							<td class="font-medium whitespace-nowrap">{symbolOf(row)}</td>
							<td class="bb-muted whitespace-nowrap max-md:hidden">
								{factsText(row.facts)}
								{#if row.facts?.market}<span class="badge badge-soft badge-sm ml-1"
										>{row.facts.market}</span
									>{/if}
							</td>
							<td>
								<span class="badge badge-soft badge-sm"
									>{row.direction === 'long' ? m.long() : m.short()}</span
								>
							</td>
							<td class="num">{fmtAmount(row.side.qty)}</td>
							{#if buckets}
								<td class="num">{bucket(row.side.sellable)}</td>
								<td class="num">{bucket(row.side.today)}</td>
								<td class="num">{bucket(row.side.yesterday)}</td>
							{/if}
							<td class="num">{fmtAmount(row.side.avg_price, 6)}</td>
							<td class="num">
								{#if row.position.mark != null}
									{fmtAmount(row.position.mark, 6)}
								{:else}
									<span class="bb-subtle" title={m.mm_mark_unavailable()}>-</span>
								{/if}
							</td>
							<td
								class="num"
								class:up={(row.position.unrealized ?? 0) > 0}
								class:down={(row.position.unrealized ?? 0) < 0}
							>
								{fmtAmount(row.position.unrealized, 4)}
								<span class="bb-subtle">{row.position.currency}</span>
							</td>
							{#if showBase}
								<td class="num">
									{#if row.position.unrealized_base != null}
										{fmtAmount(row.position.unrealized_base, 2, 2)}
									{:else if row.position.unrealized != null}
										<span class="badge badge-soft badge-warning badge-sm"
											>{m.mm_rate_unavailable()}</span
										>
									{:else}
										-
									{/if}
								</td>
							{/if}
						</tr>
					{/each}
				</tbody>
			</table>
		</div>
		{#if snapshot.missing_marks?.length}
			<div class="p-2">
				<Notice tone="warn" compact
					>{m.mm_missing_marks({ symbols: snapshot.missing_marks.join(', ') })}</Notice
				>
			</div>
		{/if}
	{/if}
</Panel>
