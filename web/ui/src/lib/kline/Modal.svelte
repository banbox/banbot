<script lang="ts">
  import * as m from '$lib/paraglide/messages.js'
  import { tick, type Snippet } from 'svelte';
  import Icon from '$lib/Icon.svelte';

  interface PropsType {
    width?: number | string
    title: string
    buttons?: string[]
    show: boolean
    center?: boolean
    children?: Snippet<[]>
    click?: (type: string) => void
  }

  let {
    width = 400,
    title = "",
    buttons = ['confirm'],
    show = $bindable(false),
    center = false,
    children,
    click
  }: PropsType = $props();

  const titleId = $props.id();
  const bodyId = `${titleId}-body`;
  let backdrop = $state<HTMLDivElement>();
  let box = $state<HTMLDivElement>();

  function handleButtonClick(type: string, e: MouseEvent) {
    e.stopPropagation()
    if (type === 'close') {
      show = false;
    }
    click && click(type)
  }

  function getButtonClass(type: string): string {
    switch (type) {
      case 'confirm':
      case 'download':
        return 'btn-primary';
      case 'cancel':
        return 'btn-ghost';
      default:
        return '';
    }
  }

  function getButtonLabel(type: string): string {
    const message = m[type as keyof typeof m];
    return typeof message === 'function' ? (message as () => string)() : type;
  }

  function close(e: Event){
    show = false
    e.stopPropagation()
    click && click('close')
  }

  const focusable = 'a[href], button:not([disabled]), input:not([disabled]):not([type="hidden"]), select:not([disabled]), textarea:not([disabled]), [tabindex]:not([tabindex="-1"])';

  function isTopmost() {
    const open = document.querySelectorAll('.modal.modal-open');
    return open.length > 0 && open[open.length - 1] === backdrop;
  }

  function handleKeydown(e: KeyboardEvent) {
    if (!show || !box || !isTopmost()) return;
    if (e.key === 'Escape') {
      if (e.isComposing) return;
      e.preventDefault();
      close(e);
      return;
    }
    if (e.key !== 'Tab') return;
    // 焦点留在弹窗内循环
    const items = [...box.querySelectorAll<HTMLElement>(focusable)].filter(el => el.offsetParent !== null);
    if (!items.length) {
      e.preventDefault();
      box.focus();
      return;
    }
    const first = items[0], last = items[items.length - 1];
    const active = document.activeElement;
    if (!box.contains(active)) {
      e.preventDefault();
      first.focus();
    } else if (e.shiftKey && (active === first || active === box)) {
      e.preventDefault();
      last.focus();
    } else if (!e.shiftKey && active === last) {
      e.preventDefault();
      first.focus();
    }
  }

  // 打开时把焦点移入弹窗（优先 data-autofocus 的控件），关闭时还给触发它的元素
  $effect(() => {
    if (!show) return;
    const opener = document.activeElement instanceof HTMLElement ? document.activeElement : null;
    void tick().then(() => {
      if (!box || box.contains(document.activeElement)) return;
      (box.querySelector<HTMLElement>('[data-autofocus]') ?? box).focus({ preventScroll: true });
    });
    return () => {
      if (opener?.isConnected) opener.focus({ preventScroll: true });
    };
  });
</script>

<svelte:window onkeydown={handleKeydown} />

{#if show}
  <div class="modal modal-open" bind:this={backdrop}
    onclick={(e) => { if (e.target === e.currentTarget) close(e); else e.stopPropagation(); }}>
    <div class="modal-box bb-modal" bind:this={box} role="dialog" aria-modal="true"
      aria-labelledby={title ? titleId : undefined} aria-describedby={title ? undefined : bodyId} tabindex="-1"
      style="width: {width}px;">
      {#if title}
        <header class="bb-modal-head">
          <h3 id={titleId} class="min-w-0 flex-1 truncate text-sm font-semibold">{title}</h3>
          <button type="button" class="btn btn-sm btn-square btn-ghost -mr-1.5" aria-label={m.close()} title={m.close()} onclick={close}>
            <Icon name="x" class="size-4" />
          </button>
        </header>
      {:else if buttons.length === 0}
        <!-- 没有标题也没有操作按钮时，关闭按钮收进右上角 -->
        <button type="button" class="bb-modal-x btn btn-sm btn-square btn-ghost" aria-label={m.close()} title={m.close()} onclick={close}>
          <Icon name="x" class="size-4" />
        </button>
      {/if}

      <div id={bodyId} class="bb-modal-body {title ? '' : 'is-compact'} {center ? 'flex justify-center items-center' : ''}">
        {#if children}
          {@render children()}
        {/if}
      </div>

      {#if buttons.length > 0}
        <footer class="bb-modal-foot">
          {#each buttons as btn}
            <button type="button" class="btn btn-sm {getButtonClass(btn)}"
              onclick={(e) => handleButtonClick(btn, e)}>{getButtonLabel(btn)}</button>
          {/each}
        </footer>
      {/if}
    </div>
  </div>
{/if}

<style>
  .bb-modal {
    display: flex;
    flex-direction: column;
    max-width: calc(100vw - 1.5rem);
    max-height: calc(100dvh - 2rem);
    padding: 0;
    overflow: hidden;
    outline: none;
  }
  .bb-modal-head {
    display: flex;
    align-items: center;
    gap: 0.75rem;
    flex: none;
    min-height: 2.75rem;
    padding: 0.25rem 1rem;
    border-bottom: 1px solid var(--color-base-300);
  }
  .bb-modal-body {
    flex: 1 1 auto;
    min-height: 3.75rem;
    padding: 0.875rem 1rem;
    overflow: auto;
    overscroll-behavior: contain;
  }
  /* 无标题的确认弹窗：内容加操作区的紧凑布局，没有空标题栏 */
  .bb-modal-body.is-compact { min-height: 0; padding: 1.125rem 1rem 1rem; }
  .bb-modal-body.is-compact + .bb-modal-foot { border-top: 0; padding-top: 0; padding-bottom: 0.875rem; }
  .bb-modal-x { position: absolute; top: 0.375rem; right: 0.375rem; z-index: 1; }
  .bb-modal-x + .bb-modal-body.is-compact { padding-right: 2.75rem; }
  /* 列表型内容贴边显示：内容根元素加 bb-modal-bleed */
  .bb-modal-body > :global(.bb-modal-bleed) {
    margin: -0.875rem -1rem;
  }
  /* 第一个按钮（通常是主操作）排在最右 */
  .bb-modal-foot {
    display: flex;
    flex-direction: row-reverse;
    flex-wrap: wrap;
    gap: 0.5rem;
    flex: none;
    padding: 0.625rem 1rem;
    border-top: 1px solid var(--color-base-300);
  }
</style>
