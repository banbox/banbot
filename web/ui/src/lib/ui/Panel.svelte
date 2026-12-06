<script lang="ts">
  import type { Snippet } from 'svelte';

  interface Props {
    title?: string;
    /** 标题元素的 id，供 aria-labelledby 引用 */
    titleId?: string;
    /** 标题旁的计数或状态 */
    count?: number | string;
    /** 面板头部右侧的操作或筛选 */
    actions?: Snippet;
    /** flush：内容贴边（表格、图表）；默认带内边距 */
    flush?: boolean;
    /** 面板底部的操作区或分页 */
    footer?: Snippet;
    class?: string;
    children: Snippet;
  }
  let { title, titleId, count, actions, flush = false, footer, class: classes = '', children }: Props = $props();
</script>

<section class="bb-panel {classes}">
  {#if title || actions}
    <div class="bb-panel-head">
      <h2 class="bb-panel-title" id={titleId}>
        {title}{#if count !== undefined}<span class="bb-panel-count">{count}</span>{/if}
      </h2>
      {#if actions}<div class="bb-toolbar">{@render actions()}</div>{/if}
    </div>
  {/if}
  <div class={flush ? 'bb-panel-flush' : 'bb-panel-body'}>{@render children()}</div>
  {#if footer}<div class="bb-panel-foot">{@render footer()}</div>{/if}
</section>

<style>
  .bb-panel-foot {
    display: flex;
    align-items: center;
    flex-wrap: wrap;
    justify-content: flex-end;
    gap: 0.5rem;
    padding: 0.5rem 0.75rem;
    border-top: 1px solid var(--color-base-300);
  }
  .bb-panel-count {
    margin-left: 0.5rem;
    color: var(--bb-subtle);
    font-weight: 400;
    font-variant-numeric: tabular-nums;
  }
</style>
