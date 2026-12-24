<script lang="ts">
	import { leverageText } from '$lib/dash/account-snapshot';
	import type { Snippet } from 'svelte';
	import { displayTimezone } from '$lib/stores/timezone';
	import { fmtTime } from '$lib/dateutil';
	import { fmtAmount } from '$lib/common';
	import { fmtOrderDrawdown, fmtPct } from '$lib/format';
	import * as m from '$lib/paraglide/messages';
	import type { ExOrder, InOutOrder } from '$lib/order/types';
	import { Kpi, SideTag } from '$lib/ui';
	import Copyable from './Copyable.svelte';
	import DetailDrawer from './DetailDrawer.svelte';
	import OrderLifecycle from './OrderLifecycle.svelte';
	import OrderExcursion from './OrderExcursion.svelte';
	import type { OrderEvent } from './lifecycle';
	import { exitTagText } from './exit-tag';

	let {
		show = $bindable(false),
		order = undefined,
		lifecycleExchange,
		recordedSignalsOnly = false,
		loadLifecycle,
		diagnostics,
		actions
	}: {
		show?: boolean;
		order?: InOutOrder | null;
		editable?: boolean;
		lifecycleExchange?: string;
		recordedSignalsOnly?: boolean;
		loadLifecycle?: (id: number) => Promise<OrderEvent[]>;
		diagnostics?: Snippet<[InOutOrder]>;
		/** 抽屉底部的操作区，例如平仓 */
		actions?: Snippet<[InOutOrder]>;
	} = $props();

	// 将 order 设置为可响应的状态
	let currentOrder = $derived<InOutOrder | null>(order ?? null);
	let recorded = $state.raw<OrderEvent[]>([]);
	let lifecycleFailed = $state(false);

	$effect(() => {
		const id = order?.id;
		recorded = [];
		lifecycleFailed = false;
		if (!show || !id || !loadLifecycle) return;
		let active = true;
		void loadLifecycle(id)
			.then((events) => {
				if (active) recorded = events;
			})
			.catch(() => {
				if (active) lifecycleFailed = true;
			});
		return () => {
			active = false;
		};
	});

	// 订单状态数组
	const InOutStatus = [
		m.no_enter(),
		m.part_enter(),
		m.full_enter(),
		m.part_exit(),
		m.full_exit(),
		m.deleted()
	];

	function getExStatusText(status: number, filled: number): string {
		if (status === 0) {
			return m.no_filled();
		} else if (status === 1) {
			return m.part_ok();
		} else if (status === 2) {
			if (filled && filled > 0) {
				return m.filled();
			}
			return m.closed();
		} else {
			return m.live_unknown();
		}
	}

	// 订单状态对应的徽标色
	const statusBadge = [
		'badge-warning',
		'badge-warning',
		'badge-success',
		'badge-info',
		'badge-neutral',
		'badge-error'
	];

	const orderTypes: Record<string, () => string> = {
		market: m.market_order,
		limit: m.limit_order
	};
	const orderTypeText = (type: string | undefined) =>
		type ? (orderTypes[type.toLowerCase()]?.() ?? type) : '-';
	// a price of zero means none was set
	const fmtPrice = (price: number | undefined) => (price ? fmtAmount(price) : '-');
</script>

{#snippet exOrder(title: string, od: ExOrder, tag: string, at: number, isEnter: boolean)}
	<section class="bb-section">
		<h3 class="bb-section-title">
			{title}
			<span class="badge badge-soft badge-sm">{getExStatusText(od.status, od.filled)}</span>
			<span class="bb-subtle font-normal">{fmtTime(at, $displayTimezone)}</span>
		</h3>
		<div class="bb-dl-cols">
			<dl class="bb-dl">
				<dt>{isEnter ? m.enter_tag() : m.exit_tag()}</dt>
				<dd>{(isEnter ? tag : exitTagText(tag)) || '-'}</dd>
				<dt>{m.order_type()}</dt>
				<dd>{orderTypeText(od.order_type)}</dd>
				<dt>{m.side()}</dt>
				<dd>
					{#if od.side}<SideTag side={od.side} />{:else}-{/if}
				</dd>
				{#if isEnter}
					<dt>{m.trigger_price()}</dt>
					<dd>{fmtPrice(currentOrder?.stop)}</dd>
				{/if}
				<dt>{isEnter ? m.enter_price() : m.exit_price()}</dt>
				<dd>
					{od.order_type?.toLowerCase() === 'market' && !od.price
						? m.market_order()
						: fmtPrice(od.price)}
				</dd>
				<dt>{m.amount()}</dt>
				<dd>{fmtAmount(od.amount)}</dd>
				{#if isEnter}
					<dt>{m.cost()}</dt>
					<dd>{fmtAmount(currentOrder?.quote_cost)}</dd>
				{/if}
			</dl>
			<dl class="bb-dl">
				<dt>{m.order_id()}</dt>
				<dd><Copyable value={od.order_id} /></dd>
				<dt>{m.update_time()}</dt>
				<dd>{fmtTime(od.update_at, $displayTimezone)}</dd>
				{#if od.filled > 0}
					<dt>{m.average_price()}</dt>
					<dd>{fmtAmount(od.average)}</dd>
					<dt>{m.filled_amount()}</dt>
					<dd>{fmtAmount(od.filled)}</dd>
					<dt>{m.fee()}</dt>
					<dd>{fmtAmount(od.fee)} {od.fee_type ?? ''}</dd>
				{/if}
			</dl>
		</div>
	</section>
{/snippet}

<DetailDrawer
	title={m.order_details()}
	bind:show
	width="54rem"
	actions={actions && currentOrder ? drawerActions : undefined}
>
	{#snippet meta()}
		{#if currentOrder}
			<span class="font-medium wrap-anywhere">{currentOrder.symbol}</span>
			<span class="bb-muted">{currentOrder.timeframe}</span>
			<SideTag side={currentOrder.short ? 'short' : 'long'} />
			{#if leverageText(currentOrder.leverage)}<span class="bb-muted"
					>{leverageText(currentOrder.leverage)}</span
				>{/if}
			<span class="badge badge-soft badge-sm {statusBadge[currentOrder.status] ?? ''}"
				>{InOutStatus[currentOrder.status] ?? currentOrder.status}</span
			>
		{/if}
	{/snippet}
	{#if currentOrder}
		<section class="bb-section">
			<div class="bb-kpis">
				<Kpi
					compact
					label={m.profit()}
					value={fmtAmount(currentOrder.profit)}
					trend={currentOrder.profit}
				/>
				<Kpi
					compact
					label={m.profit_rate()}
					value={fmtPct(currentOrder.profit_rate, 2, { sign: true })}
					trend={currentOrder.profit_rate}
				/>
				<Kpi compact label={m.max_pft_rate()} value={fmtPct(currentOrder.max_pft_rate)} />
				<Kpi
					compact
					label={m.max_draw_down()}
					value={fmtOrderDrawdown(currentOrder.max_draw_down)}
				/>
			</div>
		</section>

		<section class="bb-section">
			<h3 class="bb-section-title">{m.basic_info()}</h3>
			<div class="bb-dl-cols">
				<dl class="bb-dl">
					<dt>{m.col_id()}</dt>
					<dd><Copyable value={currentOrder.id} /></dd>
					{#if currentOrder.order_ref}
						<dt>{m.ux24_order_ref()}</dt>
						<dd class="break-all"><Copyable value={currentOrder.order_ref} /></dd>
					{/if}
					<dt>{m.task_id()}</dt>
					<dd>{currentOrder.task_id ?? '-'}</dd>
					<dt>{m.strategy()}</dt>
					<dd>{currentOrder.strategy}:{currentOrder.stg_ver}</dd>
					<dt>{m.init_price()}</dt>
					<dd>{fmtAmount(currentOrder.init_price)}</dd>
				</dl>
				<dl class="bb-dl">
					<dt>{m.enter_price()}</dt>
					<dd>
						{fmtAmount(currentOrder.enter?.average || currentOrder.enter?.price)}
						<span class="bb-subtle"
							>{currentOrder.enter_at ? fmtTime(currentOrder.enter_at, $displayTimezone) : ''}</span
						>
					</dd>
					<dt>{m.exit_price()}</dt>
					<dd>
						{fmtAmount(currentOrder.exit?.average || currentOrder.exit?.price)}
						<span class="bb-subtle"
							>{currentOrder.exit_at ? fmtTime(currentOrder.exit_at, $displayTimezone) : ''}</span
						>
					</dd>
					{@render protection(currentOrder)}
					{#if currentOrder.status < 4 && currentOrder.curPrice}
						<dt>{m.cur_price()}</dt>
						<dd class="font-medium">{fmtAmount(currentOrder.curPrice)}</dd>
					{/if}
				</dl>
			</div>
			{#if diagnostics}<div class="mt-3">{@render diagnostics(currentOrder)}</div>{/if}
		</section>

		{#if lifecycleExchange !== undefined}
			{#key currentOrder.id}
				{#if show}
					{#key currentOrder}
						<section class="bb-section">
							<OrderExcursion order={currentOrder} exchange={lifecycleExchange} />
							{#if lifecycleFailed}<p class="mb-2 text-xs text-warning">
									{m.order_event_history_unavailable()}
								</p>{/if}
							<OrderLifecycle
								order={currentOrder}
								exchange={lifecycleExchange}
								{recorded}
								{recordedSignalsOnly}
							/>
						</section>
					{/key}
				{/if}
			{/key}
		{/if}

		{#if currentOrder.enter}
			{@render exOrder(
				m.enter_order(),
				currentOrder.enter,
				currentOrder.enter_tag,
				currentOrder.enter_at,
				true
			)}
		{/if}
		{#if currentOrder.exit_tag && currentOrder.exit}
			{@render exOrder(
				m.exit_order(),
				currentOrder.exit,
				currentOrder.exit_tag,
				currentOrder.exit_at,
				false
			)}
		{/if}

		{#if currentOrder.info}
			<section class="bb-section">
				<h3 class="bb-section-title">{m.additional_info()}</h3>
				<pre class="bb-json">{JSON.stringify(currentOrder.info, null, 2)}</pre>
			</section>
		{/if}
	{/if}
</DetailDrawer>

<!-- an open order always says whether it has a stop; a finished one only shows what it had -->
{#snippet protection(od: InOutOrder)}
	{@const open = od.status < 4}
	{@const ladder = (od.info?.TakeProfits?.rungs ?? []).filter(
		(rung: { price?: number }) => rung.price
	)}
	{#if open || od.info?.StopLoss?.price}
		<dt>{m.ux23_stop_loss_trigger()}</dt>
		<dd>{od.info?.StopLoss?.price ? fmtAmount(od.info.StopLoss.price) : m.ux23_not_set()}</dd>
	{/if}
	{#if od.info?.CallbackPct}
		<dt>{m.ux23_trailing_stop()}</dt>
		<dd>{fmtAmount(od.info.CallbackPct)}%</dd>
	{/if}
	{#if open || od.info?.TakeProfit?.price || ladder.length}
		<dt>{m.ux23_take_profit_trigger()}</dt>
		<dd>
			{ladder.length
				? ladder.map((rung: { price: number }) => fmtAmount(rung.price)).join(' / ')
				: od.info?.TakeProfit?.price
					? fmtAmount(od.info.TakeProfit.price)
					: m.ux23_not_set()}
		</dd>
	{/if}
{/snippet}

{#snippet drawerActions()}
	{#if currentOrder}{@render actions?.(currentOrder)}{/if}
{/snippet}
