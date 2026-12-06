<script lang="ts">
  import type { Snippet } from 'svelte';
  import { displayTimezone } from '$lib/stores/timezone';
  import { fmtTime } from '$lib/dateutil';
  import * as m from '$lib/paraglide/messages';
  import type { Position } from '$lib/order/types';
  import Icon from '$lib/Icon.svelte';
  import { fmtAmount } from '$lib/common';
  import { alerts } from '$lib/stores/alerts';
  import DetailDrawer from './DetailDrawer.svelte';

  let {
    show = $bindable(false),
    pos = undefined,
    actions,
  }: {
    show?: boolean;
    pos?: Position | null;
    /** 抽屉底部的操作区，例如平仓 */
    actions?: Snippet<[Position]>;
  } = $props();

  // 将 pos 设置为可响应的状态
  let currentPos = $state<Position | null>(null);

  // 监听 pos 变化
  $effect(() => {
    currentPos = pos ?? null;
  });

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

<DetailDrawer title={m.position_details()} bind:show={show} width="46rem" actions={actions && currentPos ? drawerActions : undefined}>
  {#snippet meta()}
    {#if currentPos}
      <span class="font-medium wrap-anywhere">{currentPos.symbol}</span>
      <span class="badge badge-soft badge-sm">{currentPos.side.toLowerCase() === 'long' ? m.long() : m.short()}</span>
      <span class="bb-muted">{currentPos.leverage}x</span>
      <span class="badge badge-soft badge-sm">{currentPos.marginMode}</span>
    {/if}
  {/snippet}
  {#if currentPos}
    <section class="bb-section">
      <div class="bb-kpis">
        <div class="bb-kpi">
          <span class="bb-kpi-label">{m.unrealized_pnl()}</span>
          <span class="bb-kpi-value {trendClass(currentPos.unrealizedPnl)}">{fmtAmount(currentPos.unrealizedPnl)}</span>
        </div>
        <div class="bb-kpi">
          <span class="bb-kpi-label">{m.percentage_change()}</span>
          <span class="bb-kpi-value {trendClass(currentPos.percentage)}">{formatPercent(currentPos.percentage)}</span>
        </div>
        <div class="bb-kpi">
          <span class="bb-kpi-label">{m.notional()}</span>
          <span class="bb-kpi-value">{currentPos.notional == null ? '-' : fmtAmount(currentPos.notional)}</span>
        </div>
        <div class="bb-kpi">
          <span class="bb-kpi-label">{m.liquidation_price()}</span>
          <span class="bb-kpi-value">{currentPos.liquidationPrice ? fmtAmount(currentPos.liquidationPrice) : '-'}</span>
        </div>
      </div>
    </section>

    <section class="bb-section">
      <h3 class="bb-section-title">{m.basic_info()}</h3>
      <div class="bb-dl-cols">
        <dl class="bb-dl">
          <dt>ID</dt>
          <dd>
            {#if currentPos.id}
              <span class="inline-flex max-w-full items-center gap-1">
                <span class="min-w-0 font-mono wrap-anywhere">{currentPos.id}</span>
                <button type="button" class="btn btn-ghost btn-xs btn-square shrink-0" title={m.copy_id()} aria-label={m.copy_id()}
                  onclick={() => currentPos?.id && copyToClipboard(currentPos.id.toString())}><Icon name="doc-copy" class="size-3.5" /></button>
              </span>
            {:else}-{/if}
          </dd>
          <dt>{m.update_time()}</dt><dd>{fmtTime(currentPos.timestamp, $displayTimezone)}</dd>
        </dl>
        <dl class="bb-dl">
          <dt>{m.margin_mode()}</dt><dd>{currentPos.marginMode || '-'}</dd>
          <dt>{m.isolated()}</dt><dd>{currentPos.isolated ? m.yes() : m.no()}</dd>
        </dl>
      </div>
    </section>

    <section class="bb-section">
      <h3 class="bb-section-title">{m.price_amount()}</h3>
      <div class="bb-dl-cols">
        <dl class="bb-dl">
          <dt>{m.entry_price()}</dt><dd>{fmtAmount(currentPos.entryPrice)}</dd>
          <dt>{m.mark_price()}</dt><dd>{fmtAmount(currentPos.markPrice)}</dd>
        </dl>
        <dl class="bb-dl">
          <dt>{m.contracts()}</dt><dd>{fmtAmount(currentPos.contracts)}</dd>
          <dt>{m.contract_size()}</dt><dd>{fmtAmount(currentPos.contractSize)}</dd>
        </dl>
      </div>
    </section>

    <section class="bb-section">
      <h3 class="bb-section-title">{m.margin_details()}</h3>
      <div class="bb-dl-cols">
        <dl class="bb-dl">
          <dt>{m.initial_margin()}</dt><dd>{fmtAmount(currentPos.initialMargin)}</dd>
          <dt>{m.maintenance_margin()}</dt><dd>{fmtAmount(currentPos.maintenanceMargin)}</dd>
          <dt>{m.collateral()}</dt><dd>{fmtAmount(currentPos.collateral)}</dd>
        </dl>
        <dl class="bb-dl">
          <dt>{m.margin_ratio()}</dt><dd>{formatPercent(currentPos.marginRatio)}</dd>
          <dt>{m.initial_margin_percentage()}</dt><dd>{formatPercent(currentPos.initialMarginPercentage)}</dd>
          <dt>{m.maintenance_margin_percentage()}</dt><dd>{formatPercent(currentPos.maintenanceMarginPercentage)}</dd>
        </dl>
      </div>
    </section>

    {#if currentPos.info}
      <section class="bb-section">
        <h3 class="bb-section-title">{m.additional_info()}</h3>
        <pre class="bb-json">{JSON.stringify(currentPos.info, null, 2)}</pre>
      </section>
    {/if}
  {/if}
</DetailDrawer>

{#snippet drawerActions()}
  {#if currentPos}{@render actions?.(currentPos)}{/if}
{/snippet}
