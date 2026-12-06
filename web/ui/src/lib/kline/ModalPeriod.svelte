<script lang="ts">
  import Modal from "./Modal.svelte"
  import { getContext } from "svelte";
  import * as m from '$lib/paraglide/messages.js'
  import { ChartSave, ChartCtx } from "./chart";
  import type { Writable } from "svelte/store";
  import type { Period } from "./types";

  let { show = $bindable() } = $props();
  
  const title = m.timeframe();
  const save = getContext('save') as Writable<ChartSave>;
  const ctx = getContext('ctx') as Writable<ChartCtx>;
  
  const periods = [
    { timeframe: '1m', multiplier: 1, timespan: 'minute', secs: 60 },
    { timeframe: '5m', multiplier: 5, timespan: 'minute', secs: 300 },
    { timeframe: '15m', multiplier: 15, timespan: 'minute', secs: 900 },
    { timeframe: '30m', multiplier: 30, timespan: 'minute', secs: 1800 },
    { timeframe: '1h', multiplier: 1, timespan: 'hour', secs: 3600 },
    { timeframe: '4h', multiplier: 4, timespan: 'hour', secs: 14400 },
    { timeframe: '1d', multiplier: 1, timespan: 'day', secs: 86400 },
    { timeframe: '1w', multiplier: 1, timespan: 'week', secs: 604800 },
    { timeframe: '1M', multiplier: 1, timespan: 'month', secs: 2592000 },
  ] as const satisfies readonly Period[];

  // 数量为 1 时用单数文案（英文 1 Minute / 5 Minutes；中文两者相同）
  const singular = {
    minute: m.kline_period_minute, hour: m.kline_period_hour, day: m.kline_period_day,
    week: m.kline_period_week, month: m.kline_period_month,
  };
  const unitName = (period: (typeof periods)[number]) =>
    (period.multiplier === 1 ? singular[period.timespan] : m[period.timespan])().trim();

  function handlePeriodClick(period: Period) {
    $ctx.clickSymbolPeriod += 1;
    $save.period = period;
    show = false;
  }

  // 方向键在周期之间移动焦点
  function moveFocus(event: KeyboardEvent) {
    const step = { ArrowRight: 1, ArrowDown: 3, ArrowLeft: -1, ArrowUp: -3 }[event.key];
    if (!step) return;
    const buttons = [...(event.currentTarget as HTMLElement).querySelectorAll<HTMLButtonElement>('button')];
    const next = buttons[buttons.indexOf(document.activeElement as HTMLButtonElement) + step];
    if (next) {
      event.preventDefault();
      next.focus();
    }
  }
</script>

<Modal {title} width={340} bind:show={show} buttons={[]}>
  <!-- svelte-ignore a11y_no_static_element_interactions -->
  <div class="grid grid-cols-3 gap-1" onkeydown={moveFocus}>
    {#each periods as period}
      {@const current = period.timeframe === $save.period?.timeframe}
      <button type="button" class="period" class:is-current={current} aria-pressed={current}
        data-autofocus={current ? '' : undefined} onclick={() => handlePeriodClick(period)}>
        <span class="font-medium">{period.timeframe}</span>
        <span class="period-name">{period.multiplier} {unitName(period)}</span>
      </button>
    {/each}
  </div>
</Modal>

<style>
  .period {
    display: flex;
    flex-direction: column;
    align-items: flex-start;
    padding: 0.375rem 0.625rem;
    border-radius: var(--radius-field);
    font-size: 0.8125rem;
    line-height: 1.3;
    text-align: left;
    cursor: pointer;
    transition: background-color 150ms var(--bb-ease);
  }
  .period:hover { background: var(--bb-hover); }
  .period-name { font-size: 0.75rem; color: var(--bb-subtle); }
  .period.is-current { background: var(--bb-selected); color: var(--bb-link); }
  .period.is-current .period-name { color: inherit; }
</style>
