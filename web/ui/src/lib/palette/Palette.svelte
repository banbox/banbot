<script lang="ts">
  import Icon from '$lib/Icon.svelte';
  import * as m from '../paraglide/messages';
  import { localItems, remoteItems, type DashboardCapabilities } from './catalog';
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
      .filter(item => matchesPaletteItem(item, term)) : [])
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

<button type="button" class="btn btn-ghost btn-circle shrink-0 {live ? 'btn-sm' : ''}"
  aria-label={m.palette_title()} title={m.palette_title()} aria-haspopup="dialog"
  aria-keyshortcuts="Meta+K Control+K" onclick={show}>
  <Icon name="search" class="size-5" />
</button>

<dialog bind:this={dialog} class="palette-dialog px-3 pt-3 sm:pt-[12vh]" aria-labelledby={titleId}
  onkeydown={navigateResults} onclose={() => { if (!dialog.open) open = false; }}
  onclick={event => { if (event.target === dialog) dismiss(); }}>
  <div class="flex max-h-[min(32rem,calc(100dvh-1.5rem))] w-full max-w-xl flex-col gap-2 overflow-hidden rounded-lg bg-base-100 p-3 text-base-content shadow-xl sm:p-4">
    <div class="flex items-center justify-between gap-2">
      <h2 id={titleId} class="text-base font-semibold">{m.palette_title()}</h2>
      <button type="button" class="btn btn-ghost btn-sm btn-circle" aria-label={m.close()} onclick={dismiss}>
        <Icon name="x" class="size-5" />
      </button>
    </div>
    <input type="search" class="input w-full shrink-0" bind:this={input} bind:value={query}
      aria-label={m.search()} placeholder={m.palette_placeholder()} autocomplete="off" maxlength="120" />

    <div class="overflow-y-auto overscroll-contain" aria-busy={phase === 'loading'}>
      {#if !ready || phase === 'loading'}
        <p role="status" class="flex items-center gap-2 px-2 py-1.5 text-sm">
          <span class="loading loading-spinner loading-xs" aria-hidden="true"></span>{m.palette_loading()}
        </p>
      {:else if live && !hasAccount}
        <p role="status" class="px-2 py-1.5 text-sm">{m.palette_select_account()}</p>
      {:else if phase === 'denied'}
        <p role="status" class="px-2 py-1.5 text-sm text-error">{m.palette_denied()}</p>
      {:else if phase === 'error' || phase === 'partial'}
        <div class="flex flex-wrap items-center justify-between gap-2 px-2 py-1.5 text-sm">
          <p role="status" class="text-error">{phase === 'partial' ? m.palette_partial() : m.palette_error()}</p>
          <button type="button" class="btn btn-outline btn-xs" onclick={() => retry++}>{m.palette_retry()}</button>
        </div>
      {:else if !entries.length}
        <p role="status" class="px-2 py-1.5 text-sm">{m.palette_empty()}</p>
      {/if}

      <ul bind:this={list} class="space-y-0.5">
        {#each entries as item}
          {@const style = 'flex min-h-10 w-full items-center gap-2 rounded-sm px-2 py-1.5 text-left text-sm hover:bg-base-200 focus-visible:bg-base-200 focus-visible:outline focus-visible:outline-primary'}
          <li>
            {#snippet label()}
              <span class="min-w-0 flex-1 break-all">
                {item.label}
                {#if item.detail}<span class="block text-xs text-base-content/70">{item.detail}</span>{/if}
              </span>
              <span class="max-w-1/3 shrink-0 text-right text-xs text-base-content/70">{item.category}</span>
            {/snippet}
            {#if item.href}
              <a class={style} data-palette-result href={item.href}
                data-sveltekit-reload={item.reload ? '' : undefined} onclick={dismiss}>{@render label()}</a>
            {:else if item.action}
              <button type="button" class={style} data-palette-result onclick={() => { dismiss(); item.action?.(); }}>
                {@render label()}
              </button>
            {/if}
          </li>
        {/each}
      </ul>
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

  :global {
    aside:has([data-dashboard-palette]) + div > header.navbar {
      position: relative;
      z-index: 10;

      @media (max-width: 639px) {
        display: grid;
        grid-template-columns: auto minmax(0, 1fr);
        height: auto;
        gap: 0.25rem;
        padding-block: 0.25rem;

        > :is(.navbar-start, .navbar-center, .navbar-end) {
          width: auto;
          min-width: 0;
        }

        .navbar-center :is(ul, li, details) {
          min-width: 0;
          max-width: 100%;
        }

        .navbar-center summary {
          display: block;
          overflow: hidden;
          text-overflow: ellipsis;
          white-space: nowrap;
          line-height: 1.9rem;
        }

        .navbar-end {
          grid-column: 1 / -1;
          flex-wrap: wrap;
        }
      }
    }
  }
</style>
