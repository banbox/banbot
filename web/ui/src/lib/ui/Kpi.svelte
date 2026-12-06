<script lang="ts">
  import type { Snippet } from 'svelte';

  interface Props {
    label: string;
    value?: string | number;
    sub?: string;
    /** 数值的涨跌着色：正为涨、负为跌；不传则中性 */
    trend?: number | null;
    /** 文本或时间戳类的值（周期列表、时间、时长、状态词）：用小号半粗体，不放大、不折行成大字 */
    compact?: boolean;
    children?: Snippet;
  }
  let { label, value, sub, trend, compact = false, children }: Props = $props();

  // 数值变化时闪一次；首次渲染与从空值载入不闪
  let node = $state<HTMLElement>();
  let previous: string | number | undefined;
  $effect(() => {
    const next = value;
    if (previous !== undefined && next !== undefined && next !== previous && node) {
      node.classList.remove('bb-flash');
      void node.offsetWidth;
      node.classList.add('bb-flash');
    }
    previous = next;
  });
</script>

<div class="bb-kpi">
  <span class="bb-kpi-label">{label}</span>
  <span class="bb-kpi-value" bind:this={node} class:text-sm={compact} class:font-semibold={compact} class:up={!!trend && trend > 0} class:down={!!trend && trend < 0}>
    {#if children}{@render children()}{:else}{value ?? '-'}{/if}
  </span>
  {#if sub}<span class="bb-kpi-sub">{sub}</span>{/if}
</div>
