<script lang="ts" generics="T">
  /**
   * 弹窗内的「搜索框 + 紧凑列表」：品种、指标、时区选择共用。
   * 输入框保持焦点，方向键移动高亮行，回车选中；鼠标悬停与键盘共用同一个高亮行。
   */
  import type { Snippet } from 'svelte';
  import Icon from '$lib/Icon.svelte';
  import * as m from '$lib/paraglide/messages.js';

  let {
    items,
    key,
    filter,
    pick,
    row,
    placeholder,
    selected,
    loading = false,
    limit = 200,
    hint = 'select',
    actions,
  }: {
    items: T[];
    key: (item: T) => string;
    /** keyword 已转小写 */
    filter: (item: T, keyword: string) => boolean;
    pick: (item: T) => void;
    row: Snippet<[T]>;
    placeholder: string;
    /** 当前已选中（或已开启）的项 */
    selected?: (item: T) => boolean;
    loading?: boolean;
    /** 最多渲染的行数，其余提示继续输入 */
    limit?: number;
    hint?: 'select' | 'toggle';
    /** 搜索框右侧的操作按钮 */
    actions?: Snippet;
  } = $props();

  const uid = $props.id();
  let keyword = $state('');
  let active = $state(0);
  let list = $state<HTMLUListElement>();

  const matched = $derived.by(() => {
    const kw = keyword.trim().toLowerCase();
    return kw ? items.filter(item => filter(item, kw)) : items;
  });
  const shown = $derived(matched.slice(0, limit));
  const current = $derived(Math.min(active, Math.max(shown.length - 1, 0)));

  function move(next: number) {
    if (!shown.length) return;
    active = (next + shown.length) % shown.length;
    list?.children[active]?.scrollIntoView({ block: 'nearest' });
  }

  function onkeydown(event: KeyboardEvent) {
    if (event.isComposing) return;
    if (event.key === 'ArrowDown') { event.preventDefault(); move(current + 1); }
    else if (event.key === 'ArrowUp') { event.preventDefault(); move(current - 1); }
    else if (event.key === 'Home' && !keyword) { event.preventDefault(); move(0); }
    else if (event.key === 'End' && !keyword) { event.preventDefault(); move(shown.length - 1); }
    else if (event.key === 'Enter' && shown[current] !== undefined) {
      event.preventDefault();
      pick(shown[current]);
    }
  }
</script>

<div class="bb-modal-bleed pick">
  <div class="pick-search">
    <Icon name="search" class="size-4 shrink-0 bb-subtle" />
    <input type="text" class="pick-input" data-autofocus role="combobox" aria-expanded="true"
      aria-controls="{uid}-list" aria-autocomplete="list"
      aria-activedescendant={shown.length ? `${uid}-${current}` : undefined}
      aria-label={placeholder} {placeholder} autocomplete="off" spellcheck="false"
      bind:value={keyword} oninput={() => active = 0} {onkeydown} />
    {#if actions}<div class="flex shrink-0 items-center gap-1">{@render actions()}</div>{/if}
  </div>

  <div class="pick-body">
    {#if loading}
      <div class="pick-status" role="status">
        <span class="loading loading-spinner loading-xs" aria-hidden="true"></span>{m.loading()}
      </div>
    {:else if !shown.length}
      <div class="pick-status" role="status">{keyword.trim() ? m.kline_no_match() : m.no_data()}</div>
    {/if}
    <ul class="pick-list" role="listbox" id="{uid}-list" aria-label={placeholder} bind:this={list}>
      {#if !loading}
        {#each shown as item, i (key(item))}
          <!-- svelte-ignore a11y_click_events_have_key_events -->
          <li role="option" id="{uid}-{i}" class="pick-row" class:is-active={i === current}
            aria-selected={selected ? selected(item) : i === current}
            onmousemove={() => { if (active !== i) active = i; }} onclick={() => pick(item)}>
            {@render row(item)}
          </li>
        {/each}
      {/if}
    </ul>
  </div>
  {#if !loading && matched.length > shown.length}
    <p class="pick-more">{m.kline_more_results({ count: matched.length - shown.length })}</p>
  {/if}

  <div class="pick-hints" aria-hidden="true">
    <span><kbd class="kbd kbd-xs"><Icon name="chevron-updown" class="size-3" /></kbd>{m.kline_hint_navigate()}</span>
    <span><kbd class="kbd kbd-xs">Enter</kbd>{hint === 'toggle' ? m.kline_hint_toggle() : m.kline_hint_select()}</span>
    <span><kbd class="kbd kbd-xs">Esc</kbd>{m.kline_hint_close()}</span>
  </div>
</div>

<style>
  .pick {
    display: flex;
    flex-direction: column;
    min-height: 0;
  }
  .pick-search {
    display: flex;
    align-items: center;
    gap: 0.5rem;
    flex: none;
    height: 2.5rem;
    padding-inline: 1rem 0.5rem;
    border-bottom: 1px solid var(--color-base-300);
  }
  .pick-input {
    flex: 1;
    min-width: 0;
    height: 100%;
    background: transparent;
    font-size: 0.875rem;
    outline: none;
  }
  .pick-input::placeholder { color: var(--bb-subtle); }
  .pick-body {
    height: min(22rem, calc(100dvh - 14rem));
    overflow-y: auto;
    overscroll-behavior: contain;
  }
  .pick-list { padding: 0.25rem; }
  .pick-row {
    display: flex;
    align-items: center;
    gap: 0.5rem;
    height: 2rem;
    padding-inline: 0.75rem;
    border-radius: var(--radius-field);
    font-size: 0.8125rem;
    cursor: pointer;
  }
  .pick-row.is-active { background: var(--bb-selected); }
  .pick-status {
    display: flex;
    align-items: center;
    gap: 0.5rem;
    padding: 0.75rem 1rem 0;
    font-size: 0.8125rem;
    color: var(--bb-muted);
  }
  .pick-more {
    padding: 0.375rem 1rem;
    border-top: 1px solid var(--color-base-300);
    font-size: 0.75rem;
    color: var(--bb-subtle);
  }
  .pick-hints {
    display: flex;
    flex-wrap: wrap;
    gap: 0.25rem 1rem;
    flex: none;
    padding: 0.375rem 1rem;
    border-top: 1px solid var(--color-base-300);
    font-size: 0.75rem;
    color: var(--bb-subtle);
  }
  .pick-hints span { display: inline-flex; align-items: center; gap: 0.25rem; }
  @media (pointer: coarse) {
    .pick-row { height: 2.5rem; }
    .pick-hints { display: none; }
  }
</style>
