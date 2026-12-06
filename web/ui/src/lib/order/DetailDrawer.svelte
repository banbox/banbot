<script lang="ts">
  import type { Snippet } from 'svelte';
  import Icon from '$lib/Icon.svelte';
  import * as m from '$lib/paraglide/messages';

  // 右侧详情抽屉：查看详情时不遮住左侧的表格或图表
  let { show = $bindable(false), title, width = '48rem', meta, actions, children }: {
    show?: boolean;
    title: string;
    /** 抽屉宽度，窄屏自动占满 */
    width?: string;
    /** 标题右侧的状态标记 */
    meta?: Snippet;
    /** 底部操作区：查看类操作在左，危险操作在右 */
    actions?: Snippet;
    children: Snippet;
  } = $props();

  function onKey(event: KeyboardEvent) {
    // 抽屉之上还有确认弹窗时，Esc 留给弹窗
    if (show && event.key === 'Escape' && !document.querySelector('.modal.modal-open')) show = false;
  }

  function focusOnOpen(node: HTMLElement) {
    const opener = document.activeElement;
    node.focus();
    return {
      destroy() {
        if (opener instanceof HTMLElement && opener.isConnected) opener.focus();
      }
    };
  }
</script>

<svelte:window onkeydown={onKey} />

{#if show}
  <div class="bb-drawer-scrim" aria-hidden="true" onclick={() => show = false}></div>
  <div class="bb-drawer" style="--bb-drawer-w: {width}" role="dialog" aria-modal="true" aria-label={title}>
    <header class="bb-drawer-head">
      <h2 class="bb-drawer-title">{title}</h2>
      {#if meta}<div class="bb-drawer-meta">{@render meta()}</div>{/if}
      <button type="button" class="btn btn-ghost btn-sm btn-square ml-auto shrink-0" aria-label={m.close()}
        title={m.close()} use:focusOnOpen onclick={() => show = false}>
        <Icon name="x" class="size-4" />
      </button>
    </header>
    <div class="bb-drawer-body">{@render children()}</div>
    {#if actions}<footer class="bb-drawer-foot">{@render actions()}</footer>{/if}
  </div>
{/if}

<style>
  .bb-drawer-scrim {
    position: fixed;
    inset: 0;
    z-index: 60;
    background: oklch(0% 0 0 / 0.32);
  }
  .bb-drawer {
    position: fixed;
    inset-block: 0;
    right: 0;
    z-index: 61;
    display: flex;
    flex-direction: column;
    width: min(var(--bb-drawer-w), 100vw);
    border-left: 1px solid var(--color-base-300);
    background: var(--color-base-100);
    box-shadow: -12px 0 32px oklch(0% 0 0 / 0.14);
  }
  .bb-drawer-head {
    display: flex;
    align-items: center;
    flex-wrap: wrap;
    gap: 0.375rem 0.625rem;
    min-height: 3rem;
    padding: 0.375rem 0.5rem 0.375rem 1rem;
    border-bottom: 1px solid var(--color-base-300);
  }
  .bb-drawer-title { font-size: 0.9375rem; font-weight: 600; }
  .bb-drawer-meta {
    display: flex;
    align-items: center;
    flex-wrap: wrap;
    gap: 0.375rem 0.5rem;
    min-width: 0;
    font-size: 0.8125rem;
  }
  .bb-drawer-body { flex: 1; min-height: 0; overflow-y: auto; overscroll-behavior: contain; }
  .bb-drawer-foot {
    display: flex;
    align-items: center;
    flex-wrap: wrap;
    gap: 0.5rem;
    padding: 0.625rem 1rem;
    border-top: 1px solid var(--color-base-300);
  }
</style>
