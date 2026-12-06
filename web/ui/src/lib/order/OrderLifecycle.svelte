<script lang="ts">
  import { displayTimezone } from '$lib/stores/timezone';
  import { fmtDateStrTZ } from '$lib/dateutil';
  import { fmtAmount } from '$lib/common';
  import * as m from '$lib/paraglide/messages';
  import type { InOutOrder } from './types';
  import { mergeOrderLifecycle, type OrderEvent } from './lifecycle';
  import OrderEventChart from './OrderEventChart.svelte';
  import Icon from '$lib/Icon.svelte';

  let { order, exchange, recorded = [], recordedSignalsOnly = false }: {
    order: InOutOrder;
    exchange?: string;
    recorded?: OrderEvent[];
    recordedSignalsOnly?: boolean;
  } = $props();
  let selected = $state<OrderEvent>();
  const events = $derived(mergeOrderLifecycle(order, recorded, recordedSignalsOnly));
  const canChart = $derived(Boolean(exchange && /^\d+[smhdw]$/.test(order.timeframe)));
  const markers = $derived(events.flatMap(event =>
    event.time
      ? [{ time: event.time, label: eventName(event) }]
      : []));

  function eventName(event: OrderEvent): string {
    switch (event.stage) {
      case 'created': return m.wp16_order_created();
      case 'signal': return event.side === 'enter' ? m.wp16_entry_signal() : m.wp16_exit_signal();
      case 'accepted': return m.order_event_accepted();
      case 'submitted': return event.side === 'enter' ? m.wp16_entry_submitted() : m.wp16_exit_submitted();
      case 'confirmed': return m.order_event_confirmed();
      case 'partialFill': return m.order_event_partial_fill();
      case 'fill': return event.side === 'enter' ? m.wp16_entry_fill() : m.wp16_exit_fill();
      case 'edit': return m.order_event_edit();
      case 'cancelRequested': return m.order_event_cancel_requested();
      case 'canceled': return m.order_event_canceled();
      case 'stopLoss': return m.wp16_stop_loss_edits();
      case 'takeProfit': return m.wp16_take_profit_edits();
      case 'closeReason': return m.wp16_close_reason();
    }
  }
</script>

<section>
  <h3 class="text-[0.8125rem] font-semibold">{m.wp16_lifecycle()}</h3>
  <p class="bb-subtle mt-0.5 mb-2 text-xs">{m.wp16_lifecycle_basis()}</p>
  <div class="bb-scroll-x overflow-x-auto">
    <table class="table table-xs">
      <thead>
        <tr><th>{m.wp16_event()}</th><th>{m.time()} ({$displayTimezone})</th><th>{m.order_details()}</th></tr>
      </thead>
      <tbody>
        {#each events as event}
          <tr class={event === selected ? 'bg-(--bb-selected)' : ''}>
            <th scope="row" class="font-medium">{eventName(event)}</th>
            <td class="whitespace-nowrap">
              {#if event.time && canChart}
                <button type="button" class="btn btn-ghost btn-xs gap-1 tabular-nums" aria-pressed={event === selected}
                  title={m.wp16_event_candles()} onclick={() => selected = event}>
                  <Icon name="candles" class="size-3.5" />
                  {fmtDateStrTZ(event.time, 'YYYY-MM-DD HH:mm:ss.SSS', $displayTimezone)}
                </button>
              {:else if event.time}
                {fmtDateStrTZ(event.time, 'YYYY-MM-DD HH:mm:ss.SSS', $displayTimezone)}
              {:else}
                -
              {/if}
            </td>
            <td class="break-all">
              {#if event.tag || event.orderId || event.prices || event.quantity !== undefined || event.previousPrice !== undefined}
                <div class="flex flex-wrap gap-x-2">
                  {#if event.tag}<span>{event.tag}</span>{/if}
                  {#if event.orderId}<span class="font-mono">{event.orderId}</span>{/if}
                  {#if event.quantity !== undefined}<span>{m.filled_amount()} {fmtAmount(event.quantity, 8, 0, String(event.quantity))}</span>{/if}
                  {#if event.previousPrice !== undefined}<span>{m.wp16_previous_price()} {fmtAmount(event.previousPrice, 8, 0, String(event.previousPrice))}</span>{/if}
                  {#if event.prices}<span>{m.price()} {event.prices.map(price => fmtAmount(price, 8, 0, String(price))).join(' / ')}</span>{/if}
                </div>
              {:else}
                -
              {/if}
            </td>
          </tr>
        {/each}
      </tbody>
    </table>
  </div>
  {#if selected?.time && exchange && canChart}
    <div class="mt-2">
      <OrderEventChart symbol={order.symbol} {exchange} timeframe={order.timeframe} events={markers} focus={selected.time} />
    </div>
  {/if}
</section>
