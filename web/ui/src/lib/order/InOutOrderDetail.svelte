<script lang="ts">
  import type { Snippet } from 'svelte';
  import { displayTimezone } from '$lib/stores/timezone';
  import { fmtTime } from '$lib/dateutil';
  import { fmtAmount } from '$lib/common';
  import * as m from '$lib/paraglide/messages';
  import type { ExOrder, InOutOrder } from '$lib/order/types';
  import Icon from '$lib/Icon.svelte';
  import { alerts } from '$lib/stores/alerts';
  import DetailDrawer from './DetailDrawer.svelte';
  import OrderLifecycle from './OrderLifecycle.svelte';
  import OrderExcursion from './OrderExcursion.svelte';
  import type { OrderEvent } from './lifecycle';

  let { 
    show=$bindable(false),
    order=undefined,
    // editable 仅为兼容调用方保留：详情只读，订单的写操作走页面上的平仓流程
    editable: _editable = false,
    lifecycleExchange,
    recordedSignalsOnly = false,
    loadLifecycle,
    diagnostics,
    actions,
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
  let currentOrder = $state<InOutOrder | null>(null);
  let recorded = $state.raw<OrderEvent[]>([]);
  let lifecycleFailed = $state(false);
  
  // 监听 order 变化
  $effect(() => {
    currentOrder = order ?? null;
  });

  $effect(() => {
    const id = order?.id;
    recorded = [];
    lifecycleFailed = false;
    if (!show || !id || !loadLifecycle) return;
    let active = true;
    void loadLifecycle(id).then(events => {
      if (active) recorded = events;
    }).catch(() => {
      if (active) lifecycleFailed = true;
    });
    return () => { active = false; };
  });

  // 订单状态数组
  const InOutStatus = [m.no_enter(), m.part_enter(), m.full_enter(), m.part_exit(), m.full_exit(), m.deleted()];

  function getExStatusText(status: number, filled: number): string {
    if(status === 0){
      return m.no_filled();
    }else if (status === 1){
      return m.part_ok();
    }else if (status === 2){
      if (filled && filled > 0){
        return m.filled()
      }
      return m.closed();
    }else{
      return m.live_unknown()
    }
  }

  // 订单状态对应的徽标色
  const statusBadge = ['badge-warning', 'badge-warning', 'badge-success', 'badge-info', 'badge-neutral', 'badge-error'];

  function trendClass(value: number | undefined): string {
    return !value ? '' : value > 0 ? 'up' : 'down';
  }

  // 复制ID到剪贴板
  function copyToClipboard(text: string) {
    void navigator.clipboard.writeText(text).then(() => alerts.success(m.copied()));
  }

  // 格式化百分比
  function formatPercent(value: number | undefined): string {
    if (value === undefined) return "-";
    return (value * 100).toFixed(2) + "%";
  }
</script>

{#snippet copyable(value: string | number | undefined | null)}
  {#if value !== undefined && value !== null && value !== ''}
    <span class="inline-flex max-w-full items-center gap-1">
      <span class="min-w-0 font-mono wrap-anywhere">{value}</span>
      <button type="button" class="btn btn-ghost btn-xs btn-square shrink-0" title={m.copy_id()} aria-label={m.copy_id()}
        onclick={() => copyToClipboard(String(value))}><Icon name="doc-copy" class="size-3.5" /></button>
    </span>
  {:else}-{/if}
{/snippet}

{#snippet exOrder(title: string, od: ExOrder, tag: string, at: number, isEnter: boolean)}
  <section class="bb-section">
    <h3 class="bb-section-title">
      {title}
      <span class="badge badge-soft badge-sm">{getExStatusText(od.status, od.filled)}</span>
      <span class="bb-subtle font-normal">{fmtTime(at, $displayTimezone)}</span>
    </h3>
    <div class="bb-dl-cols">
      <dl class="bb-dl">
        <dt>{isEnter ? m.enter_tag() : m.exit_tag()}</dt><dd>{tag || '-'}</dd>
        <dt>{m.order_type()}</dt><dd>{od.order_type || '-'}</dd>
        <dt>{m.side()}</dt><dd>{od.side || '-'}</dd>
        {#if isEnter}
          <dt>{m.trigger_price()}</dt><dd>{fmtAmount(currentOrder?.stop)}</dd>
        {/if}
        <dt>{isEnter ? m.enter_price() : m.exit_price()}</dt><dd>{fmtAmount(od.price)}</dd>
        <dt>{m.amount()}</dt><dd>{fmtAmount(od.amount)}</dd>
        {#if isEnter}
          <dt>{m.cost()}</dt><dd>{fmtAmount(currentOrder?.quote_cost)}</dd>
        {/if}
      </dl>
      <dl class="bb-dl">
        <dt>{m.order_id()}</dt><dd>{@render copyable(od.order_id)}</dd>
        <dt>{m.update_time()}</dt><dd>{fmtTime(od.update_at, $displayTimezone)}</dd>
        {#if od.filled > 0}
          <dt>{m.average_price()}</dt><dd>{fmtAmount(od.average)}</dd>
          <dt>{m.filled_amount()}</dt><dd>{fmtAmount(od.filled)}</dd>
          <dt>{m.fee()}</dt><dd>{fmtAmount(od.fee)} {od.fee_type ?? ''}</dd>
        {/if}
      </dl>
    </div>
  </section>
{/snippet}

<DetailDrawer title={m.order_details()} bind:show={show} width="54rem" actions={actions && currentOrder ? drawerActions : undefined}>
  {#snippet meta()}
    {#if currentOrder}
      <span class="font-medium wrap-anywhere">{currentOrder.symbol}</span>
      <span class="bb-muted">{currentOrder.timeframe}</span>
      <span class="badge badge-soft badge-sm">{currentOrder.short ? m.short() : m.long()}</span>
      <span class="bb-muted">{currentOrder.leverage}x</span>
      <span class="badge badge-soft badge-sm {statusBadge[currentOrder.status] ?? ''}">{InOutStatus[currentOrder.status] ?? currentOrder.status}</span>
    {/if}
  {/snippet}
  {#if currentOrder}
    <section class="bb-section">
      <div class="bb-kpis">
        <div class="bb-kpi">
          <span class="bb-kpi-label">{m.profit()}</span>
          <span class="bb-kpi-value {trendClass(currentOrder.profit)}">{fmtAmount(currentOrder.profit)}</span>
        </div>
        <div class="bb-kpi">
          <span class="bb-kpi-label">{m.profit_rate()}</span>
          <span class="bb-kpi-value {trendClass(currentOrder.profit_rate)}">{formatPercent(currentOrder.profit_rate)}</span>
        </div>
        <div class="bb-kpi">
          <span class="bb-kpi-label">{m.max_pft_rate()}</span>
          <span class="bb-kpi-value">{formatPercent(currentOrder.max_pft_rate)}</span>
        </div>
        <div class="bb-kpi">
          <span class="bb-kpi-label">{m.max_draw_down()}</span>
          <span class="bb-kpi-value">{currentOrder.max_draw_down?.toFixed(2) ?? '-'}%</span>
        </div>
      </div>
    </section>

    <section class="bb-section">
      <h3 class="bb-section-title">{m.basic_info()}</h3>
      <div class="bb-dl-cols">
        <dl class="bb-dl">
          <dt>ID</dt><dd>{@render copyable(currentOrder.id)}</dd>
          <dt>{m.task_id()}</dt><dd>{currentOrder.task_id ?? '-'}</dd>
          <dt>{m.strategy()}</dt><dd>{currentOrder.strategy}:{currentOrder.stg_ver}</dd>
          <dt>{m.init_price()}</dt><dd>{fmtAmount(currentOrder.init_price)}</dd>
        </dl>
        <dl class="bb-dl">
          <dt>{m.enter_price()}</dt>
          <dd>
            {fmtAmount(currentOrder.enter?.price)}
            <span class="bb-subtle">{currentOrder.enter_at ? fmtTime(currentOrder.enter_at, $displayTimezone) : ''}</span>
          </dd>
          <dt>{m.exit_price()}</dt>
          <dd>
            {fmtAmount(currentOrder.exit?.price)}
            <span class="bb-subtle">{currentOrder.exit_at ? fmtTime(currentOrder.exit_at, $displayTimezone) : ''}</span>
          </dd>
          {#if currentOrder.status < 4 && currentOrder.curPrice}
            <dt>{m.cur_price()}</dt><dd class="font-medium">{fmtAmount(currentOrder.curPrice)}</dd>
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
              {#if lifecycleFailed}<p class="mb-2 text-xs text-warning">{m.order_event_history_unavailable()}</p>{/if}
              <OrderLifecycle order={currentOrder} exchange={lifecycleExchange} {recorded} {recordedSignalsOnly} />
            </section>
          {/key}
        {/if}
      {/key}
    {/if}

    {#if currentOrder.enter}
      {@render exOrder(m.enter_order(), currentOrder.enter, currentOrder.enter_tag, currentOrder.enter_at, true)}
    {/if}
    {#if currentOrder.exit_tag && currentOrder.exit}
      {@render exOrder(m.exit_order(), currentOrder.exit, currentOrder.exit_tag, currentOrder.exit_at, false)}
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
