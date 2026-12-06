<script lang="ts">
  import * as m from '$lib/paraglide/messages.js'
  import type { BotTicket } from '$lib/dash/types';
  import {postApi} from '$lib/netio'
  import { browser } from '$app/env';
  import {loadBotAccounts, save} from '$lib/dash/store';

  let submitting = $state(false);
  let errorLines = $state<string[]>([]);
  let fieldErrors = $state<{ url?: string | null; user?: string | null; pass?: string | null }>({});
  let urlPlaceholder = $state('');

  let {newBot}: {newBot: (m: BotTicket) => void} = $props()

  let empty: BotTicket = {
    name: '',
    url: '',
    user_name: '',
    password: '',
    env: '',
    market: '',
    token: '',
    accounts: {},
  };

  let model: BotTicket = $state(empty);

  if (browser) {
    urlPlaceholder = `${window.location.protocol}//12.34.56.78:8001`;
  }

  function validateUrl(value: string): string | null {
    if (!value) return m.this_is_required();
    if (!/^(https?:\/\/)\S+/.test(value)) return m.not_url();
    return null;
  }

  function validateRequired(value: string): string | null {
    return value ? null : m.this_is_required();
  }

  async function handleSubmit(e: Event) {
    e.preventDefault();
    const urlError = validateUrl(model.url);
    const userError = validateRequired(model.user_name);
    const passError = validateRequired(model.password);

    fieldErrors = { url: urlError, user: userError, pass: passError };
    errorLines = [];
    if (urlError || userError || passError) return;

    submitting = true;

    try {
      const data = await postApi(`${model.url}/api/login`, {
        username: model.user_name,
        password: model.password,
      });
      if (data.code === 200) {
        model.name = data.name;
        model.token = data.token;
        model.env = data.env;
        model.market = data.market;
        model.accounts = data.accounts || {};
        const oldNum = $save.tickets.filter(bot => bot.url === model.url && bot.user_name === model.user_name).length;
        const info = $state.snapshot(model);
        if (oldNum == 0) {
          save.update(s => {
            s.tickets.push(info);
            return s;
          });
        }
        await loadBotAccounts(info);
        newBot(info);
      } else if (data.code === 401) {
        errorLines = [m.bad_user_pwd()];
      } else {
        errorLines = [m.bad_url({url: model.url})];
        if (model.url !== window?.location.origin) {
          errorLines.push(m.bad_url_cors({url: window.location.origin}));
        }
      }
    } catch (error) {
      errorLines = [m.connect_failed({err: error as string})];
      console.error('login error', error);
    } finally {
      submitting = false;
    }
  }
</script>

<form onsubmit={handleSubmit} class="flex flex-col gap-3" novalidate>
  <label class="flex flex-col gap-1 text-sm" for="bot_url">
    <span class="bb-muted">{m.bot_url()}</span>
    <input
      id="bot_url"
      type="url"
      inputmode="url"
      autocomplete="url"
      bind:value={model.url}
      placeholder={urlPlaceholder}
      aria-invalid={fieldErrors.url ? 'true' : undefined}
      aria-describedby="bot_url_hint"
      class="input input-sm w-full"
    />
    {#if fieldErrors.url}
      <span id="bot_url_hint" class="text-error text-xs" role="alert">{fieldErrors.url}</span>
    {:else}
      <span id="bot_url_hint" class="bb-subtle text-xs">{m.dashm_add_bot_hint()}</span>
    {/if}
  </label>

  <label class="flex flex-col gap-1 text-sm" for="user_name">
    <span class="bb-muted">{m.user_name()}</span>
    <input
      id="user_name"
      type="text"
      autocomplete="username"
      bind:value={model.user_name}
      placeholder={m.input_username()}
      aria-invalid={fieldErrors.user ? 'true' : undefined}
      class="input input-sm w-full"
    />
    {#if fieldErrors.user}<span class="text-error text-xs" role="alert">{fieldErrors.user}</span>{/if}
  </label>

  <label class="flex flex-col gap-1 text-sm" for="password">
    <span class="bb-muted">{m.password()}</span>
    <input
      id="password"
      type="password"
      autocomplete="current-password"
      bind:value={model.password}
      placeholder={m.input_password()}
      aria-invalid={fieldErrors.pass ? 'true' : undefined}
      class="input input-sm w-full"
    />
    {#if fieldErrors.pass}<span class="text-error text-xs" role="alert">{fieldErrors.pass}</span>{/if}
  </label>

  {#if errorLines.length}
    <div class="text-error text-[0.8125rem] wrap-anywhere" role="alert">
      {#each errorLines as line}<p>{line}</p>{/each}
    </div>
  {/if}

  <div class="mt-1 flex justify-end">
    <button type="submit" class="btn btn-sm btn-primary" disabled={submitting}>
      {#if submitting}
        <span class="loading loading-spinner loading-xs" aria-hidden="true"></span>
      {/if}
      {m.login_bot()}
    </button>
  </div>
</form>
