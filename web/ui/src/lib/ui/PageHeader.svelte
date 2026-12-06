<script lang="ts">
  import type { Snippet } from 'svelte';
  import Icon from '$lib/Icon.svelte';

  interface Props {
    title: string;
    /** 一句话说明当前页面的用途或范围，可省略 */
    description?: string;
    /** 返回上级页面的链接与名称 */
    backHref?: string;
    backLabel?: string;
    /** 标题右侧的状态标记，例如环境或运行状态 */
    meta?: Snippet;
    /** 页面级操作，主操作放最后 */
    actions?: Snippet;
    /** 标题下方的页内导航（tabs）或筛选条 */
    children?: Snippet;
  }
  let { title, description, backHref, backLabel, meta, actions, children }: Props = $props();
</script>

<header class="bb-page-header">
  {#if backHref}
    <a href={backHref} class="bb-back"><Icon name="arrow-left" class="size-3.5" />{backLabel}</a>
  {/if}
  <div class="bb-page-header-row">
    <div class="bb-page-heading">
      <h1>{title}</h1>
      {#if meta}{@render meta()}{/if}
    </div>
    {#if actions}<div class="bb-page-actions">{@render actions()}</div>{/if}
  </div>
  {#if description}<p class="bb-page-desc">{description}</p>{/if}
  {#if children}<div class="bb-page-sub">{@render children()}</div>{/if}
</header>

<style>
  .bb-page-header { display: flex; flex-direction: column; gap: 0.25rem; min-width: 0; }
  .bb-back {
    display: inline-flex;
    align-items: center;
    gap: 0.25rem;
    align-self: flex-start;
    font-size: 0.75rem;
    color: var(--bb-muted);
  }
  .bb-back:hover { color: var(--bb-link); }
  .bb-page-header-row {
    display: flex;
    align-items: center;
    flex-wrap: wrap;
    gap: 0.5rem 1rem;
    min-height: 2.25rem;
  }
  .bb-page-heading {
    display: flex;
    align-items: center;
    flex-wrap: wrap;
    gap: 0.5rem 0.625rem;
    margin-right: auto;
    min-width: 0;
  }
  h1 {
    font-size: 1.25rem;
    font-weight: 600;
    line-height: 1.3;
    letter-spacing: -0.01em;
    overflow-wrap: anywhere;
  }
  .bb-page-actions { display: flex; align-items: center; flex-wrap: wrap; gap: 0.5rem; }
  .bb-page-desc { max-width: 72ch; font-size: 0.8125rem; color: var(--bb-muted); }
  .bb-page-sub { margin-top: 0.5rem; }
</style>
