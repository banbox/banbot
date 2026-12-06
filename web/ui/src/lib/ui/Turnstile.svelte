<script lang="ts">
  import { onDestroy, onMount } from 'svelte';
  import * as m from '$lib/paraglide/messages.js';
  import { loadTurnstile, type TurnstileApi } from './turnstile-loader';

  interface Props {
    siteKey: string;
    /** 验证通过后的一次性 token；未通过、过期或被重置时为空串 */
    token?: string;
  }
  let { siteKey, token = $bindable('') }: Props = $props();

  type Phase = 'loading' | 'ready' | 'failed';
  let phase = $state<Phase>('loading');
  let widgetError = $state(false);
  let container = $state<HTMLDivElement>();
  let api: TurnstileApi | undefined;
  let widgetId: string | undefined;
  let theme = $state<'light' | 'dark'>('light');
  let rendered = '';

  function readTheme(): 'light' | 'dark' {
    return document.documentElement.getAttribute('data-theme') === 'dark' ? 'dark' : 'light';
  }

  function drop() {
    if (api && widgetId !== undefined) {
      try { api.remove(widgetId); } catch { /* 组件已不在页面上 */ }
    }
    widgetId = undefined;
    rendered = '';
  }

  function draw() {
    if (!api || !container || !siteKey) return;
    const key = `${siteKey}|${theme}`;
    if (rendered === key && widgetId !== undefined) return;
    drop();
    token = '';
    widgetError = false;
    widgetId = api.render(container, {
      sitekey: siteKey,
      theme,
      callback: (value: string) => { token = value; widgetError = false; },
      'expired-callback': () => { token = ''; reset(); },
      'error-callback': () => { token = ''; widgetError = true; },
    });
    rendered = key;
  }

  /** token 只能用一次：登录失败后由父组件调用，重新出题 */
  export function reset() {
    token = '';
    widgetError = false;
    if (api && widgetId !== undefined) {
      try { api.reset(widgetId); } catch { rendered = ''; draw(); }
    }
  }

  async function load() {
    phase = 'loading';
    try {
      api = await loadTurnstile();
      phase = 'ready';
    } catch {
      phase = 'failed';
    }
  }

  onMount(() => {
    theme = readTheme();
    void load();
    const observer = new MutationObserver(() => { theme = readTheme(); });
    observer.observe(document.documentElement, { attributes: true, attributeFilter: ['data-theme'] });
    return () => observer.disconnect();
  });

  $effect(() => {
    // 脚本就绪、站点密钥或明暗主题变化时重新绘制
    void siteKey; void theme;
    if (phase === 'ready' && container) draw();
  });

  onDestroy(drop);
</script>

<div class="flex flex-col gap-1.5 text-sm">
  <span class="bb-muted">{m.lb_captcha_label()}</span>
  {#if phase === 'failed'}
    <div class="flex flex-wrap items-center gap-2 rounded border border-base-300 bg-base-200 p-2 text-[0.8125rem]" role="alert">
      <span class="text-error min-w-0 flex-1 basis-56">{m.lb_captcha_load_failed()}</span>
      <button type="button" class="btn btn-xs" onclick={load}>{m.lb_captcha_reload()}</button>
    </div>
  {:else}
    {#if phase === 'loading'}
      <p class="flex items-center gap-2 text-[0.8125rem] bb-muted" role="status">
        <span class="loading loading-spinner loading-xs" aria-hidden="true"></span>{m.lb_captcha_loading()}
      </p>
    {/if}
    <div bind:this={container} class="min-h-0 max-w-full overflow-hidden"></div>
    {#if widgetError}
      <p class="flex flex-wrap items-center gap-2 text-xs text-error" role="alert">
        {m.lb_captcha_widget_error()}
        <button type="button" class="btn btn-xs" onclick={reset}>{m.lb_captcha_retry()}</button>
      </p>
    {/if}
  {/if}
</div>
