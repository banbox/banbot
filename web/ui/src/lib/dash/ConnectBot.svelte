<script lang="ts">
  import { onMount, untrack } from 'svelte';
  import * as m from '$lib/paraglide/messages.js';
  import { browser } from '$app/env';
  import Turnstile from '$lib/ui/Turnstile.svelte';
  import PowCaptcha from '$lib/ui/PowCaptcha.svelte';
  import type { BotTicket } from '$lib/dash/types';
  import { acc, ctx, loadBotAccounts, save, saveTicket } from '$lib/dash/store';
  import { get } from 'svelte/store';
  import {
    NO_AUTH_OPTIONS, normalizeBotUrl, parseConnectionCode, retryRemaining,
    type ConnectCodeFailure, type LoginError,
  } from '$lib/dash/connect';
  import { detectHostedBot, fetchAuthOptions, loginBot, type AuthOptions } from '$lib/dash/connect-net';

  interface Props {
    /** 登录成功并已保存凭证后调用 */
    newBot: (ticket: BotTicket) => void;
    /** 预填的地址与用户名（重新登录时使用） */
    initial?: { url?: string; user?: string };
    /** 重新登录：地址只读，不显示连接码 */
    relogin?: boolean;
  }
  let { newBot, initial, relogin = false }: Props = $props();

  const uid = $props.id();
  const noOptions: AuthOptions = NO_AUTH_OPTIONS;

  let code = $state('');
  let codeError = $state('');
  let codeNote = $state('');
  // 预填值只在打开对话框时取一次，之后由用户编辑
  const init = untrack(() => ({ url: initial?.url ?? '', user: initial?.user ?? '' }));
  let url = $state(init.url);
  let user = $state(init.user);
  let secret = $state('');
  let showSecret = $state(false);
  let hostedHint = $state(false);
  let urlTouched = $state(!!init.url);

  let options = $state<AuthOptions>(noOptions);
  let optionsFor = $state('');
  // options 对应的地址：验证码组件按它重建，避免地址刚改、选项还是旧的时向新地址取题
  let optionsBase = $state('');
  let checking = $state(false);
  let token = $state('');
  let widget = $state<{ reset: () => void }>();

  let submitting = $state(false);
  let fieldErrors = $state<{ url?: string; user?: string; secret?: string }>({});
  let failure = $state<LoginError | null>(null);
  let retryUntil = $state(0);
  let now = $state(Date.now());
  const remaining = $derived(retryRemaining(retryUntil, now));
  const needCaptcha = $derived(options.captcha !== 'none');
  const blocked = $derived(submitting || remaining > 0 || (needCaptcha && !token));
  const urlPlaceholder = browser ? `${window.location.protocol}//12.34.56.78:8001` : '';

  const codeMessages: Record<ConnectCodeFailure, () => string> = {
    empty: () => '',
    prefix: m.lb_code_err_prefix,
    version: m.lb_code_err_version,
    base64: m.lb_code_err_base64,
    json: m.lb_code_err_json,
    fields: m.lb_code_err_fields,
  };

  function onCode() {
    codeNote = '';
    const result = parseConnectionCode(code);
    if (result.ok) {
      codeError = '';
      codeNote = m.lb_code_ok();
      user = result.username;
      secret = result.key;
      if (result.host) {
        url = result.host;
        urlTouched = true;
        hostedHint = false;
        void checkOptions(true);
      }
      fieldErrors = {};
    } else {
      codeError = result.reason === 'empty' ? '' : codeMessages[result.reason]();
    }
  }

  async function checkOptions(immediate = false) {
    const base = normalizeBotUrl(url);
    if (!base) {
      options = noOptions;
      optionsFor = '';
      optionsBase = '';
      return;
    }
    if (!immediate && base === optionsFor) return;
    optionsFor = base;
    checking = true;
    const result = await fetchAuthOptions(base);
    if (optionsFor !== base) return; // 已经改了地址，丢弃旧结果
    options = result;
    optionsBase = base;
    token = '';
    checking = false;
  }

  // 输入地址后 500ms 防抖检查；失焦时立即检查并规范化显示
  $effect(() => {
    void url;
    if (!browser) return;
    const timer = window.setTimeout(() => void checkOptions(), 500);
    return () => window.clearTimeout(timer);
  });

  function blurUrl() {
    const base = normalizeBotUrl(url);
    if (base && base !== url) url = base;
    void checkOptions();
  }

  // 倒计时
  $effect(() => {
    if (!retryUntil) return;
    now = Date.now();
    const timer = window.setInterval(() => {
      now = Date.now();
      if (retryRemaining(retryUntil, now) <= 0) {
        window.clearInterval(timer);
        retryUntil = 0;
        if (failure?.kind === 'rate_limited') failure = null;
      }
    }, 500);
    return () => window.clearInterval(timer);
  });

  onMount(() => {
    // 页面由某台机器人自己提供时，默认填入它的地址
    if (relogin || init.url || !browser) return;
    void detectHostedBot(window.location.origin).then((hosted) => {
      if (hosted && !urlTouched && !url) {
        url = window.location.origin;
        hostedHint = true;
        void checkOptions(true);
      }
    });
  });

  function failureText(f: LoginError, base: string): string[] {
    switch (f.kind) {
      case 'captcha_required': return [m.lb_err_captcha_required()];
      case 'captcha_failed': return [m.lb_err_captcha_failed()];
      case 'captcha_unavailable': return [m.lb_err_captcha_unavailable()];
      case 'rate_limited': return [m.lb_rate_limited()];
      case 'invalid_credentials': return [m.lb_err_bad_login()];
      case 'unreachable': {
        const lines = [m.bad_url({ url: base })];
        if (browser && base !== window.location.origin) lines.push(m.bad_url_cors({ url: window.location.origin }));
        return lines;
      }
      default: return [m.connect_failed({ err: f.detail ?? '' })];
    }
  }

  async function handleSubmit(e: Event) {
    e.preventDefault();
    if (blocked) return;
    const base = normalizeBotUrl(url);
    fieldErrors = {
      url: base ? undefined : url.trim() ? m.lb_url_invalid() : m.this_is_required(),
      user: user.trim() ? undefined : m.this_is_required(),
      secret: secret ? undefined : m.this_is_required(),
    };
    failure = null;
    if (!base || !user.trim() || !secret) return;
    url = base;
    submitting = true;
    const outcome = await loginBot(
      base, user.trim(), secret,
      !needCaptcha ? undefined : options.captcha === 'pow' ? { pow: token } : { turnstile: token },
    );
    submitting = false;
    if (!outcome.ok) {
      failure = outcome.error;
      const kind = outcome.error.kind;
      if (kind === 'rate_limited') retryUntil = Date.now() + (outcome.error.retryAfter ?? 30) * 1000;
      if (kind === 'captcha_required') void checkOptions(true);
      // token 一次性：失败后让验证组件重新出题
      token = '';
      widget?.reset();
      return;
    }
    const d = outcome.data;
    const info: BotTicket = {
      url: base,
      user_name: user.trim(),
      env: d.env,
      market: d.market,
      name: d.name,
      token: d.token,
      accounts: d.accounts,
    };
    secret = '';
    saveTicket(info);
    await loadBotAccounts(info);
    // 重新登录的是当前账户时，让它换上新 token
    const current = get(ctx).accounts.find((a) => a.id === get(save).current);
    if (current && current.url === base) acc.set(current);
    newBot(info);
  }
</script>

<form onsubmit={handleSubmit} class="flex flex-col gap-3" novalidate>
  {#if relogin}
    <p class="text-[0.8125rem] bb-muted">{m.lb_relogin_hint()}</p>
  {:else}
    <label class="flex flex-col gap-1 text-sm" for="{uid}-code">
      <span class="bb-muted">{m.lb_code_label()}</span>
      <input
        id="{uid}-code"
        type="text"
        autocomplete="off"
        spellcheck="false"
        bind:value={code}
        oninput={onCode}
        placeholder="banbot-connect:v1:..."
        aria-invalid={codeError ? 'true' : undefined}
        aria-describedby="{uid}-code-hint"
        class="input input-sm w-full font-mono"
        data-autofocus
      />
      {#if codeError}
        <span id="{uid}-code-hint" class="text-error text-xs" role="alert">{codeError}</span>
      {:else if codeNote}
        <span id="{uid}-code-hint" class="text-success text-xs" role="status">{codeNote}</span>
      {:else}
        <span id="{uid}-code-hint" class="bb-subtle text-xs">{m.lb_code_hint()}</span>
      {/if}
    </label>
  {/if}

  <label class="flex flex-col gap-1 text-sm" for="{uid}-url">
    <span class="bb-muted">{m.lb_url_label()}</span>
    <input
      id="{uid}-url"
      type="text"
      inputmode="url"
      autocomplete="url"
      spellcheck="false"
      bind:value={url}
      oninput={() => { urlTouched = true; hostedHint = false; }}
      onblur={blurUrl}
      readonly={relogin}
      placeholder={urlPlaceholder}
      aria-invalid={fieldErrors.url ? 'true' : undefined}
      aria-describedby="{uid}-url-hint"
      class="input input-sm w-full"
    />
    {#if fieldErrors.url}
      <span id="{uid}-url-hint" class="text-error text-xs" role="alert">{fieldErrors.url}</span>
    {:else if hostedHint}
      <span id="{uid}-url-hint" class="bb-subtle text-xs">{m.lb_hosted_hint()}</span>
    {:else if !relogin}
      <span id="{uid}-url-hint" class="bb-subtle text-xs">{m.lb_url_hint()}</span>
    {/if}
  </label>

  <label class="flex flex-col gap-1 text-sm" for="{uid}-user">
    <span class="bb-muted">{m.user_name()}</span>
    <input
      id="{uid}-user"
      type="text"
      autocomplete="username"
      bind:value={user}
      placeholder={m.input_username()}
      aria-invalid={fieldErrors.user ? 'true' : undefined}
      class="input input-sm w-full"
    />
    {#if fieldErrors.user}<span class="text-error text-xs" role="alert">{fieldErrors.user}</span>{/if}
  </label>

  <div class="flex flex-col gap-1 text-sm">
    <label class="bb-muted" for="{uid}-secret">{m.lb_secret_label()}</label>
    <div class="join w-full">
      <input
        id="{uid}-secret"
        type={showSecret ? 'text' : 'password'}
        autocomplete="current-password"
        bind:value={secret}
        placeholder={m.input_password()}
        aria-invalid={fieldErrors.secret ? 'true' : undefined}
        aria-describedby="{uid}-secret-hint"
        class="input input-sm join-item min-w-0 flex-1"
        data-autofocus={relogin ? '' : undefined}
      />
      <button type="button" class="btn btn-sm join-item" aria-pressed={showSecret} onclick={() => (showSecret = !showSecret)}>
        {showSecret ? m.lb_hide() : m.lb_show()}
      </button>
    </div>
    {#if fieldErrors.secret}
      <span id="{uid}-secret-hint" class="text-error text-xs" role="alert">{fieldErrors.secret}</span>
    {:else}
      <span id="{uid}-secret-hint" class="bb-subtle text-xs">{m.lb_secret_hint()}</span>
    {/if}
  </div>

  {#if options.captcha === 'pow'}
    {#key optionsBase}
      <PowCaptcha base={optionsBase} bind:token bind:this={widget} />
    {/key}
  {:else if options.captcha === 'turnstile'}
    {#key options.turnstile.siteKey}
      <Turnstile siteKey={options.turnstile.siteKey} bind:token bind:this={widget} />
    {/key}
  {:else if checking}
    <p class="flex items-center gap-2 text-xs bb-subtle" role="status">
      <span class="loading loading-spinner loading-xs" aria-hidden="true"></span>{m.lb_checking()}
    </p>
  {/if}

  <div aria-live="polite" class="contents">
    {#if failure}
      <div class="text-error text-[0.8125rem] wrap-anywhere" role="alert">
        {#each failureText(failure, normalizeBotUrl(url) ?? url) as line}<p>{line}</p>{/each}
        {#if remaining > 0}<p>{m.lb_retry_in({ n: remaining })}</p>{/if}
      </div>
    {/if}
  </div>

  <div class="mt-1 flex items-center justify-end gap-3">
    {#if options.captcha === 'turnstile' && !token && !submitting && remaining === 0}
      <span class="bb-subtle text-xs">{m.lb_captcha_first()}</span>
    {/if}
    <button type="submit" class="btn btn-sm btn-primary" disabled={blocked}>
      {#if submitting}
        <span class="loading loading-spinner loading-xs" aria-hidden="true"></span>
      {/if}
      {relogin ? m.lb_relogin() : m.login_bot()}
    </button>
  </div>
</form>
