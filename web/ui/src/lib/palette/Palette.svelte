<script lang="ts">
  import Icon from '$lib/Icon.svelte';
  import * as m from '../paraglide/messages';
  import { askItem, localItems, remoteItems, type DashboardCapabilities } from './catalog';
  import { askAssistant } from '$lib/agent/ask';
  import { isPaletteShortcut, matchesPaletteItem, type PaletteHit } from './results';

  let { live = false, host, ready = true, account, hasFactor = false, openLogs, buildProject }: {
    live?: boolean;
    host: string;
    ready?: boolean;
    account?: { account: string; token: string; env?: string };
    hasFactor?: boolean;
    openLogs?: () => void;
    buildProject?: () => void;
  } = $props();

  const titleId = $props.id();
  const mac = typeof navigator !== 'undefined' && /Mac|iPhone|iPad/.test(navigator.platform);
  let dialog: HTMLDialogElement;
  let input: HTMLInputElement;
  let list: HTMLUListElement | undefined;
  let open = $state(false);
  let query = $state('');
  let retry = $state(0);
  let phase = $state<'idle' | 'loading' | 'ready' | 'partial' | 'denied' | 'error'>('idle');
  let result = $state<{ query: string; hits: PaletteHit[] }>();
  let capabilities = $state<DashboardCapabilities>();

  const term = $derived(query.trim());
  const hasAccount = $derived(!!(account?.account && account.token && host));
  const showLocal = $derived(live ? capabilities !== undefined : phase !== 'denied');
  const entries = $derived([
    ...(result?.query === term ? remoteItems(result.hits, live) : []),
    ...(showLocal ? localItems(live, capabilities ?? {}, hasFactor, openLogs, buildProject)
      .filter(item => matchesPaletteItem(item, term)) : []),
    ...[askItem(term, askAssistant)].flatMap(item => item ? [item] : [])
  ]);

  $effect(() => {
    const q = term;
    const selected = account;
    const base = host.replace(/\/$/, '');
    const attempt = retry;
    if (!open || !ready || (live ? !hasAccount : !q)) {
      phase = 'idle';
      result = undefined;
      capabilities = undefined;
      return;
    }

    const controller = new AbortController();
    phase = 'loading';
    result = undefined;
    const delay = setTimeout(async () => {
      try {
        const headers: Record<string, string> = {};
        if (live && selected) {
          headers['X-Account'] = selected.account;
          headers['X-Authorization'] = `Bearer ${selected.token}`;
        }
        const args = new URLSearchParams({ q });
        const response = await fetch(`${base}/api/${live ? 'bot' : 'dev'}/palette?${args}`, {
          headers, cache: 'no-store', redirect: 'error',
          signal: AbortSignal.any([controller.signal, AbortSignal.timeout(5000)])
        });
        if (controller.signal.aborted) return;
        if (response.status === 401 || response.status === 403) {
          capabilities = undefined;
          phase = 'denied';
          return;
        }
        if (!response.ok) throw new Error('Palette request failed');
        const body = await response.json();
        if (controller.signal.aborted) return;
        if (!Array.isArray(body.data)) throw new Error('Invalid palette response');
        capabilities = account?.env === 'dry_run' ? { ...body.capabilities, rebate: false, tools: false } : body.capabilities ?? {};
        phase = body.partial ? 'partial' : 'ready';
        result = { query: q, hits: body.data };
      } catch {
        if (controller.signal.aborted) return;
        capabilities = undefined;
        phase = 'error';
      }
    }, q && attempt === 0 ? 180 : 0);
    return () => {
      clearTimeout(delay);
      controller.abort();
    };
  });

  function show() {
    if (dialog.open || document.querySelector('dialog[open], .modal.modal-open')) return;
    query = '';
    retry = 0;
    open = true;
    dialog.showModal();
    input.focus();
  }

  function dismiss() {
    open = false;
    dialog.close();
  }

  function shortcut(event: KeyboardEvent) {
    if (!isPaletteShortcut(event)) return;
    if (!dialog.open && document.querySelector('dialog[open], .modal.modal-open')) return;
    event.preventDefault();
    if (dialog.open) dismiss();
    else show();
  }

  function navigateResults(event: KeyboardEvent) {
    if (event.isComposing) return;
    if (event.key === 'Escape') {
      event.preventDefault();
      dismiss();
      return;
    }
    if (!['ArrowDown', 'ArrowUp', 'Enter'].includes(event.key)) return;
    const choices = [...(list?.querySelectorAll<HTMLElement>('[data-palette-result]') ?? [])];
    if (event.key === 'Enter') {
      if (event.target === input && choices.length) {
        event.preventDefault();
        choices[0].click();
      }
    } else if (event.target === input || choices.includes(event.target as HTMLElement)) {
      event.preventDefault();
      const current = choices.indexOf(event.target as HTMLElement);
      const next = event.key === 'ArrowDown' ? current + 1 : current < 0 ? choices.length - 1 : current - 1;
      (choices[next] ?? input).focus();
    }
  }
</script>

<svelte:window onkeydowncapture={shortcut} />

<button type="button" class="palette-trigger" aria-label={m.palette_title()} title={m.palette_title()}
  aria-haspopup="dialog" aria-keyshortcuts="Meta+K Control+K" onclick={show}>
  <Icon name="search" class="size-4 shrink-0" />
  <span class="palette-trigger-text">{m.nav_search()}</span>
  <kbd class="palette-trigger-kbd">{mac ? '⌘K' : 'Ctrl K'}</kbd>
</button>

<dialog bind:this={dialog} class="palette-dialog px-3 pt-3 sm:pt-[12vh]" aria-labelledby={titleId}
  onkeydown={navigateResults} onclose={() => { if (!dialog.open) open = false; }}
  onclick={event => { if (event.target === dialog) dismiss(); }}>
  <div class="palette-box">
    <h2 id={titleId} class="sr-only">{m.palette_title()}</h2>
    <div class="palette-search">
      <Icon name="search" class="size-4 shrink-0 bb-subtle" />
      <input type="search" class="palette-input" bind:this={input} bind:value={query}
        aria-label={m.search()} placeholder={m.palette_placeholder()} autocomplete="off" maxlength="120" />
      <button type="button" class="btn btn-ghost btn-sm btn-square" aria-label={m.close()} title={m.close()} onclick={dismiss}>
        <Icon name="x" class="size-4" />
      </button>
    </div>

    <div class="min-h-0 flex-1 overflow-y-auto overscroll-contain" aria-busy={phase === 'loading'}>
      {#if !ready || phase === 'loading'}
        <p role="status" class="palette-status">
          <span class="loading loading-spinner loading-xs" aria-hidden="true"></span>{m.palette_loading()}
        </p>
      {:else if live && !hasAccount}
        <p role="status" class="palette-status">{m.palette_select_account()}</p>
      {:else if phase === 'denied'}
        <p role="status" class="palette-status text-error">{m.palette_denied()}</p>
      {:else if phase === 'error' || phase === 'partial'}
        <div class="palette-status justify-between">
          <p role="status" class="text-error">{phase === 'partial' ? m.palette_partial() : m.palette_error()}</p>
          <button type="button" class="btn btn-xs" onclick={() => retry++}>{m.palette_retry()}</button>
        </div>
      {:else if !entries.length}
        <p role="status" class="palette-status">{m.palette_empty()}</p>
      {/if}

      <ul bind:this={list} class="palette-list">
        {#each entries as item}
          <li>
            {#snippet label()}
              <span class="palette-label" title={item.label}>{item.label}</span>
              {#if item.detail}<span class="palette-detail">{item.detail}</span>{/if}
              <span class="palette-category">{item.category}</span>
            {/snippet}
            {#if item.href}
              <a class="palette-row" data-palette-result href={item.href}
                data-sveltekit-reload={item.reload ? '' : undefined} onclick={dismiss}>{@render label()}</a>
            {:else if item.action}
              <button type="button" class="palette-row" data-palette-result onclick={() => { dismiss(); item.action?.(); }}>
                {@render label()}
              </button>
            {/if}
          </li>
        {/each}
      </ul>
    </div>

    <div class="palette-hints" aria-hidden="true">
      <span><kbd class="kbd kbd-xs"><Icon name="chevron-updown" class="size-3" /></kbd>{m.palette_hint_navigate()}</span>
      <span><kbd class="kbd kbd-xs">Enter</kbd>{m.palette_hint_open()}</span>
      <span><kbd class="kbd kbd-xs">Esc</kbd>{m.palette_hint_close()}</span>
    </div>
  </div>
</dialog>

<style>
  .palette-dialog {
    position: fixed;
    inset: 0;
    margin: 0;
    width: 100%;
    height: 100dvh;
    max-width: none;
    max-height: none;
    overflow: hidden;
    background: transparent;
  }

  .palette-dialog[open] {
    display: flex;
    align-items: flex-start;
    justify-content: center;
  }

  .palette-dialog::backdrop {
    background: rgb(0 0 0 / 45%);
  }

  .palette-box {
    display: flex;
    flex-direction: column;
    width: 100%;
    max-width: 36rem;
    max-height: min(30rem, calc(100dvh - 1.5rem));
    overflow: hidden;
    border: 1px solid var(--color-base-300);
    border-radius: var(--radius-box);
    background: var(--color-base-100);
    color: var(--color-base-content);
    box-shadow: 0 16px 40px -12px rgb(0 0 0 / 0.35);
  }
  :global(:root[data-theme="dark"]) .palette-box { background: var(--color-base-200); }
  .palette-search {
    display: flex;
    align-items: center;
    gap: 0.5rem;
    flex: none;
    height: 2.75rem;
    padding-inline: 0.875rem 0.375rem;
    border-bottom: 1px solid var(--color-base-300);
  }
  .palette-input {
    flex: 1;
    min-width: 0;
    height: 100%;
    background: transparent;
    font-size: 0.875rem;
    outline: none;
  }
  .palette-input::placeholder { color: var(--bb-subtle); }
  .palette-input::-webkit-search-cancel-button { display: none; }
  .palette-status {
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    gap: 0.5rem;
    padding: 0.625rem 0.875rem;
    font-size: 0.8125rem;
    color: var(--bb-muted);
  }
  .palette-list { padding: 0.25rem; }
  .palette-status + .palette-list { padding-top: 0; }
  .palette-list:empty { padding: 0; }
  /* 每行同高：名称与补充信息在同一行内截断，分类靠右弱化 */
  .palette-row {
    display: flex;
    align-items: center;
    gap: 0.625rem;
    width: 100%;
    height: 2.25rem;
    padding-inline: 0.625rem;
    border-radius: var(--radius-field);
    font-size: 0.8125rem;
    text-align: left;
    cursor: pointer;
  }
  .palette-row:hover { background: var(--bb-hover); }
  /* 键盘焦点行；焦点在输入框时，回车会打开第一行，同样标出 */
  .palette-row:focus-visible,
  .palette-box:has(.palette-input:focus) .palette-list > li:first-child > .palette-row {
    background: var(--bb-selected);
    outline: none;
  }
  .palette-label { flex: 0 1 auto; min-width: 0; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
  .palette-detail {
    flex: 1 1 0;
    min-width: 0;
    overflow: hidden;
    text-overflow: ellipsis;
    white-space: nowrap;
    font-size: 0.75rem;
    color: var(--bb-subtle);
  }
  .palette-category {
    flex: none;
    max-width: 40%;
    margin-left: auto;
    overflow: hidden;
    text-overflow: ellipsis;
    white-space: nowrap;
    text-align: right;
    font-size: 0.75rem;
    color: var(--bb-subtle);
  }
  .palette-hints {
    display: flex;
    flex-wrap: wrap;
    gap: 0.25rem 1rem;
    flex: none;
    padding: 0.375rem 0.875rem;
    border-top: 1px solid var(--color-base-300);
    font-size: 0.75rem;
    color: var(--bb-subtle);
  }
  .palette-hints span { display: inline-flex; align-items: center; gap: 0.25rem; }
  @media (pointer: coarse) {
    .palette-row { height: 2.75rem; }
    .palette-hints { display: none; }
  }

  .palette-trigger {
    display: flex;
    align-items: center;
    gap: 0.5rem;
    flex: 0 1 20rem;
    min-width: 2rem;
    height: 2rem;
    padding-inline: 0.625rem;
    border: 1px solid var(--color-base-300);
    border-radius: var(--radius-field);
    background: var(--color-base-200);
    color: var(--bb-subtle);
    font-size: 0.8125rem;
    cursor: pointer;
    transition: border-color 150ms var(--bb-ease), color 150ms var(--bb-ease);
  }
  .palette-trigger:hover { border-color: var(--bb-subtle); color: var(--color-base-content); }
  .palette-trigger-text { flex: 1; min-width: 0; overflow: hidden; text-align: left; text-overflow: ellipsis; white-space: nowrap; }
  .palette-trigger-kbd {
    flex: none;
    padding: 0 0.3125rem;
    border: 1px solid var(--color-base-300);
    border-radius: 0.1875rem;
    background: var(--color-base-100);
    font-family: inherit;
    font-size: 0.6875rem;
    line-height: 1.125rem;
  }
  @media (max-width: 639px) {
    .palette-trigger { flex: none; width: 2rem; padding: 0; justify-content: center; border-color: transparent; background: transparent; }
    .palette-trigger-text, .palette-trigger-kbd { display: none; }
  }
</style>
