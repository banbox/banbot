<script lang="ts">
  import { fmtDateStr } from '$lib/dateutil';
  import { displayTimezone } from '$lib/stores/timezone';
  import * as m from '$lib/paraglide/messages.js';
  import { normalizeWindow, type Line, type TimeWindow } from './research';

  let { lines, label, bounds, selection = null, select }: {
    lines: Line[];
    label: string;
    bounds: TimeWindow;
    selection?: TimeWindow | null;
    select?: (window: TimeWindow) => void;
  } = $props();

  const colors = ['#2582d8', '#e08727', '#25a48a', '#ad62cb', '#d05268', '#869937', '#4986a3', '#8362de', '#777'];
  let canvas = $state<HTMLCanvasElement>();
  let width = $state(0);
  let drag = $state<number | null>(null);
  let cursor = $state<number | null>(null);
  const margin = 54;
  const height = 190;
  const right = 12;
  const top = 10;
  const bottom = 26;
  const span = $derived(bounds[1] - bounds[0]);
  const date = (time: number) => fmtDateStr(time, 'YYYY-MM-DD HH:mm', $displayTimezone);
  const xAt = (time: number) => margin + (time - bounds[0]) / span * (width - margin - right);
  const timeAt = (event: PointerEvent) => {
    const left = canvas?.getBoundingClientRect().left ?? 0;
    const ratio = (event.clientX - left - margin) / (width - margin - right);
    return bounds[0] + Math.max(0, Math.min(1, ratio)) * span;
  };

  $effect(() => {
    const element = canvas;
    if (!element || width <= margin + right || span <= 0) return;
    const ctx = element.getContext('2d');
    if (!ctx) return;
    const dpr = window.devicePixelRatio || 1;
    element.width = Math.round(width * dpr);
    element.height = height * dpr;
    ctx.scale(dpr, dpr);
    ctx.font = '11px system-ui';
    let low = Infinity, high = -Infinity;
    for (const line of lines) {
      for (const [time, value] of line.points) {
        if (time < bounds[0] || time > bounds[1]) continue;
        low = Math.min(low, value);
        high = Math.max(high, value);
      }
    }
    if (!Number.isFinite(low)) return;
    if (low === high) { low -= 1; high += 1; }
    const plotHeight = height - top - bottom;
    const yAt = (value: number) => top + (high - value) / (high - low) * plotHeight;
    ctx.fillStyle = getComputedStyle(element).color;
    ctx.strokeStyle = ctx.fillStyle;
    ctx.globalAlpha = 0.72;
    for (let i = 0; i <= 4; i++) {
      const value = high - i / 4 * (high - low);
      const y = yAt(value);
      ctx.fillText(new Intl.NumberFormat(undefined, { notation: 'compact', maximumFractionDigits: 2 }).format(value), 2, y + 4);
      ctx.globalAlpha = 0.15;
      ctx.beginPath();
      ctx.moveTo(margin, y);
      ctx.lineTo(width - right, y);
      ctx.stroke();
      ctx.globalAlpha = 0.72;
    }
    ctx.fillText(date(bounds[0]), margin, height - 5);
    ctx.textAlign = 'right';
    ctx.fillText(date(bounds[1]), width - right, height - 5);
    ctx.globalAlpha = 1;
    const highlighted = drag !== null && cursor !== null ? [drag, cursor] : selection;
    if (highlighted) {
      const start = xAt(Math.min(...highlighted));
      const end = xAt(Math.max(...highlighted));
      ctx.fillStyle = 'rgba(56, 139, 222, .17)';
      ctx.fillRect(start, top, end - start, plotHeight);
    }
    lines.forEach((line, index) => {
      ctx.strokeStyle = colors[index % colors.length];
      ctx.lineWidth = 1.75;
      ctx.beginPath();
      let started = false;
      for (const [time, value] of line.points) {
        if (time < bounds[0] || time > bounds[1]) continue;
        if (started) ctx.lineTo(xAt(time), yAt(value));
        else ctx.moveTo(xAt(time), yAt(value));
        started = true;
      }
      ctx.stroke();
    });
  });

  function finish(event: PointerEvent) {
    if (drag === null) return;
    const range = normalizeWindow(bounds, drag, timeAt(event));
    if (range) select?.(range);
    drag = cursor = null;
  }
</script>

<div bind:clientWidth={width}>
  <canvas bind:this={canvas} class="block h-[190px] w-full" class:cursor-crosshair={select}
    role="img" aria-label={label}
    onpointerdown={(event) => {
      if (!select || event.button !== 0) return;
      drag = cursor = timeAt(event);
      canvas?.setPointerCapture(event.pointerId);
    }}
    onpointermove={(event) => { if (drag !== null) cursor = timeAt(event); }}
    onpointerup={finish} onpointercancel={() => drag = cursor = null}>
    {label}
  </canvas>
</div>
<ul class="flex flex-wrap items-center gap-x-4 gap-y-1 text-xs">
  {#each lines as line, index (line.label)}
    <li class="inline-flex items-center gap-1.5">
      <span class="inline-block h-0.5 w-4" style:background={colors[index % colors.length]}></span>{line.label}
    </li>
  {/each}
  {#if select && selection}
    <li class="tabular-nums">{m.time_range()} · {date(selection[0])} – {date(selection[1])}</li>
  {/if}
</ul>
