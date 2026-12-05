<script lang="ts">
  import { untrack } from 'svelte';
  import * as m from '$lib/paraglide/messages';
  import { displayTimezone } from '$lib/stores/timezone';
  import { fmtDateStrTZ } from '$lib/dateutil';
  import { backtestSignals } from './api';
  import { fillDelays, type SignalQuery, type SignalRecord } from './signals';

  let { taskID, focus, canFocus, onAvailability }: {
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
  const rows = $derived(withoutOrder ? records.filter(row => row.kind === 'signal' && !row.order_ids?.some(Boolean)) : records);

  $effect(() => {
    const task_id = taskID;
    untrack(() => reset({ task_id }));
    return () => { request++; };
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
    reset({ task_id: taskID, symbol: symbol.trim() || undefined, timeframe: timeframe.trim() || undefined });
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

<section class="border-b border-base-300 pb-3" aria-label={m.bt_signal_events()}>
  <h2 class="text-sm font-semibold mb-2">{m.bt_signal_events()}</h2>
  {#if available !== false}
    <form class="flex items-end flex-wrap gap-2 mb-2" onsubmit={apply}>
      <label class="fieldset py-0">{m.symbol()}<input class="input input-sm w-36" bind:value={symbol} /></label>
      <label class="fieldset py-0">{m.timeframe()}<input class="input input-sm w-24" bind:value={timeframe} /></label>
      <button type="submit" class="btn btn-sm btn-outline">{m.query()}</button>
      <label class="label text-sm"><input type="checkbox" class="checkbox checkbox-sm" bind:checked={withoutOrder} />{m.bt_signals_without_order()}</label>
    </form>
  {/if}
  {#if available === false}
    <p class="text-sm" role="status">{m.bt_signals_unavailable()}</p>
  {:else if rows.length}
    <div class="overflow-x-auto max-h-80">
      <table class="table table-xs table-pin-rows">
        <thead><tr>
          <th>{m.time()} ({$displayTimezone})</th><th>{m.wp16_event()}</th><th>{m.symbol()}</th>
          <th>{m.strategy()} / {m.account()}</th><th>{m.direction()}</th><th>{m.bt_signal_reason()}</th>
          <th>{m.status()}</th><th>{m.order_id()}</th><th>{m.price()} / {m.amount()}</th>
        </tr></thead>
        <tbody>
          {#each rows as row}
            {@const time = fmtDateStrTZ(row.time_ms, 'YYYY-MM-DD HH:mm:ss.SSS', $displayTimezone)}
            {@const delay = delays.get(row)}
            <tr>
              <td class="font-mono whitespace-nowrap">
                {#if canFocus(row)}
                  <button type="button" class="link link-primary" title={m.wp16_event_candles()} onclick={() => focus(row)}>{time}</button>
                {:else}{time}{/if}
              </td>
              <td>{row.kind === 'signal' ? (row.action === 'entry' ? m.wp16_entry_signal() : m.wp16_exit_signal()) : (row.action === 'entry' ? m.wp16_entry_fill() : m.wp16_exit_fill())}</td>
              <td>{row.symbol} · {row.timeframe}</td>
              <td>{row.strategy} / {row.account}</td>
              <td>{row.direction === 'long' ? m.long() : row.direction === 'short' ? m.short() : m.bt_signal_both()}</td>
              <td>{row.reason || '–'}</td>
              <td>
                {#if row.status === 'rejected'}
                  <span class="text-error">{m.bt_signal_rejected()}</span>{row.rejection ? ` · ${row.rejection}` : ''}
                {:else if row.status === 'accepted'}
                  {m.bt_signal_accepted()}
                  {#if delay !== undefined} · {m.bt_signal_fill_delay({ ms: delay })}
                  {:else if !row.order_ids?.some(Boolean) || !cursor} · {m.bt_signal_unfilled()}
                  {:else} · {m.bt_signal_fill_pending()}{/if}
                {:else}–{/if}
              </td>
              <td>{row.order_ids?.filter(Boolean).join(', ') || '–'}</td>
              <td>{row.kind === 'fill' ? `${row.price ?? '–'} / ${row.amount ?? '–'}` : '–'}</td>
            </tr>
          {/each}
        </tbody>
      </table>
    </div>
  {:else if !cursor && !loading && !failed}
    <p class="text-sm" role="status">{m.bt_signals_empty()}</p>
  {/if}
  {#if failed}<p class="text-error text-sm" role="alert">{m.bt_signals_failed()}</p>{/if}
  {#if query && (cursor || loading || failed)}
    <button type="button" class="btn btn-sm btn-ghost" disabled={loading} onclick={() => query && load(query, cursor)}>
      {loading ? m.loading() : failed ? m.query() : m.load_more()}
    </button>
  {/if}
</section>
