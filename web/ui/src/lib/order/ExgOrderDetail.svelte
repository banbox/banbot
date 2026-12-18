<script lang="ts">
	import type { Snippet } from 'svelte';
	import { displayTimezone } from '$lib/stores/timezone';
	import { fmtTime } from '$lib/dateutil';
	import { fmtAmount } from '$lib/common';
	import * as m from '$lib/paraglide/messages';
	import type { BanExgOrder } from '$lib/order/types';
	import { SideTag, StatusBadge, Trunc } from '$lib/ui';
	import { fmtPct } from '$lib/format';
	import Copyable from './Copyable.svelte';
	import DetailDrawer from './DetailDrawer.svelte';

	let {
		show = $bindable(false),
		order = undefined,
		actions
	}: {
		show?: boolean;
		order?: BanExgOrder | null;
		/** 抽屉底部的操作区 */
		actions?: Snippet<[BanExgOrder]>;
	} = $props();

	// 将order设置为响应式状态
	let currentOrder = $derived<BanExgOrder | null>(order ?? null);

	// 交易所订单状态对应的徽标色
</script>

<DetailDrawer
	title={m.order_details()}
	bind:show
	width="46rem"
	actions={actions && currentOrder ? drawerActions : undefined}
>
	{#snippet meta()}
		{#if currentOrder}
			<span class="font-medium wrap-anywhere">{currentOrder.symbol}</span>
			<SideTag side={currentOrder.side} />
			<span class="bb-muted">{currentOrder.type}</span>
			<StatusBadge status={currentOrder.status} />
		{/if}
	{/snippet}
	{#if currentOrder}
		<section class="bb-section">
			<h3 class="bb-section-title">{m.basic_info()}</h3>
			<div class="bb-dl-cols">
				<dl class="bb-dl">
					<dt>{m.order_id()}</dt>
					<dd><Copyable value={currentOrder.id} /></dd>
					<dt>{m.client_order_id()}</dt>
					<dd><Copyable value={currentOrder.clientOrderId} /></dd>
					<dt>{m.time_in_force()}</dt>
					<dd>{currentOrder.timeInForce || '-'}</dd>
				</dl>
				<dl class="bb-dl">
					<dt>{m.position_side()}</dt>
					<dd>{currentOrder.positionSide || '-'}</dd>
					<dt>{m.create_time()}</dt>
					<dd>{fmtTime(currentOrder.timestamp, $displayTimezone)}</dd>
					<dt>{m.last_update()}</dt>
					<dd>{fmtTime(currentOrder.lastUpdateTimestamp, $displayTimezone)}</dd>
				</dl>
			</div>
		</section>

		<section class="bb-section">
			<h3 class="bb-section-title">{m.price_amount()}</h3>
			<div class="bb-dl-cols">
				<dl class="bb-dl">
					<dt>{m.price()}</dt>
					<dd>{fmtAmount(currentOrder.price)}</dd>
					<dt>{m.average_price()}</dt>
					<dd>{fmtAmount(currentOrder.average)}</dd>
					<dt>{m.cost()}</dt>
					<dd>{fmtAmount(currentOrder.cost)}</dd>
				</dl>
				<dl class="bb-dl">
					<dt>{m.amount()}</dt>
					<dd>{fmtAmount(currentOrder.amount)}</dd>
					<dt>{m.filled_amount()}</dt>
					<dd>{fmtAmount(currentOrder.filled)}</dd>
					<dt>{m.remaining()}</dt>
					<dd>{fmtAmount(currentOrder.remaining)}</dd>
				</dl>
			</div>
		</section>

		<section class="bb-section">
			<h3 class="bb-section-title">{m.conditions()}</h3>
			<div class="bb-dl-cols">
				<dl class="bb-dl">
					<dt>{m.reduce_only()}</dt>
					<dd>{currentOrder.reduceOnly ? m.yes() : m.no()}</dd>
					<dt>{m.post_only()}</dt>
					<dd>{currentOrder.postOnly ? m.yes() : m.no()}</dd>
				</dl>
				{#if currentOrder.triggerPrice || currentOrder.stopPrice || currentOrder.takeProfitPrice || currentOrder.stopLossPrice}
					<dl class="bb-dl">
						{#if currentOrder.triggerPrice}
							<dt>{m.trigger_price()}</dt>
							<dd>{fmtAmount(currentOrder.triggerPrice)}</dd>
						{/if}
						{#if currentOrder.stopPrice}
							<dt>{m.stop_price()}</dt>
							<dd>{fmtAmount(currentOrder.stopPrice)}</dd>
						{/if}
						{#if currentOrder.takeProfitPrice}
							<dt>{m.take_profit_price()}</dt>
							<dd>{fmtAmount(currentOrder.takeProfitPrice)}</dd>
						{/if}
						{#if currentOrder.stopLossPrice}
							<dt>{m.stop_loss_price()}</dt>
							<dd>{fmtAmount(currentOrder.stopLossPrice)}</dd>
						{/if}
					</dl>
				{/if}
			</div>
		</section>

		{#if currentOrder.fee}
			<section class="bb-section">
				<h3 class="bb-section-title">{m.fee_info()}</h3>
				<div class="bb-dl-cols">
					<dl class="bb-dl">
						<dt>{m.fee_amount()}</dt>
						<dd>{fmtAmount(currentOrder.fee.cost)}</dd>
						<dt>{m.fee_currency()}</dt>
						<dd>{currentOrder.fee.currency ?? '-'}</dd>
					</dl>
					<dl class="bb-dl">
						<dt>{m.fee_rate()}</dt>
						<dd>{fmtPct(currentOrder.fee.rate, 4)}</dd>
						<dt>{m.is_maker()}</dt>
						<dd>{currentOrder.fee.isMaker ? m.yes() : m.no()}</dd>
					</dl>
				</div>
			</section>
		{/if}

		{#if currentOrder.trades && currentOrder.trades.length > 0}
			<section class="bb-section">
				<h3 class="bb-section-title">
					{m.trades_list()}<span class="bb-subtle font-normal">{currentOrder.trades.length}</span>
				</h3>
				<div class="bb-scroll-x -mx-4 overflow-x-auto">
					<table class="table table-sm">
						<thead>
							<tr>
								<th>{m.trade_id()}</th>
								<th>{m.trade_time()}</th>
								<th>{m.side()}</th>
								<th class="num">{m.price()}</th>
								<th class="num">{m.amount()}</th>
								<th class="num">{m.cost()}</th>
								<th>{m.is_maker()}</th>
								<th class="num">{m.fee_amount()}</th>
								<th>{m.fee_currency()}</th>
							</tr>
						</thead>
						<tbody>
							{#each currentOrder.trades as trade, _i (_i)}
								<tr>
									<td><Trunc text={String(trade.id)} mono max="7rem" /></td>
									<td class="whitespace-nowrap"
										>{fmtTime(trade.timestamp, $displayTimezone, true)}</td
									>
									<td><SideTag compact side={trade.side} /></td>
									<td class="num">{fmtAmount(trade.price)}</td>
									<td class="num">{fmtAmount(trade.amount)}</td>
									<td class="num">{fmtAmount(trade.cost)}</td>
									<td>{trade.maker ? m.yes() : m.no()}</td>
									<td class="num">{fmtAmount(trade.fee?.cost)}</td>
									<td>{trade.fee?.currency ?? '-'}</td>
								</tr>
							{/each}
						</tbody>
					</table>
				</div>
			</section>
		{/if}

		{#if currentOrder.info}
			<section class="bb-section">
				<h3 class="bb-section-title">{m.additional_info()}</h3>
				<pre class="bb-json">{JSON.stringify(currentOrder.info, null, 2)}</pre>
			</section>
		{/if}
	{/if}
</DetailDrawer>

{#snippet drawerActions()}
	{#if currentOrder}{@render actions?.(currentOrder)}{/if}
{/snippet}
