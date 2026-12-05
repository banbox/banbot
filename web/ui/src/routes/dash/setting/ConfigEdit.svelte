<script lang="ts">
  import { onMount } from 'svelte';
  import { get } from 'svelte/store';
  import { acc } from '$lib/dash/store';
  import { getAccApi, postAccApi } from '$lib/netio';
  import { remoteKey } from '$lib/dash/ops';
  import * as m from '$lib/paraglide/messages';
  import { configAccountIdentity, configChanges, configFields, discardConfigPreview } from './config-edit';
  import type { ConfigDiff, ConfigValues } from './config-edit';

  const account = configAccountIdentity(get(acc));
  const empty: ConfigValues = { display_timezone: '', show_lang_code: '' };
  let mounted = false;
  let canWrite = $state(false);
  let running = $state<ConfigValues>();
  let provenance = $state<Partial<Record<keyof ConfigValues, { running_source: string; restart_state: string }>>>({});
  let base = $state<ConfigValues>({ ...empty });
  let draft = $state<ConfigValues>({ ...empty });
  let overlay = $state('');
  let saved = $state(false);
  let preview = $state<{ id: string; key: string; diff: ConfigDiff[] }>();
  let busy = $state(false);
  let error = $state('');
  let confirmation = $state('');
  const changes = $derived(configChanges(draft, base));

  function isCurrentAccount() {
    return mounted && account === configAccountIdentity(get(acc));
  }

  async function load() {
    const response = await getAccApi('/config_edit');
    if (!isCurrentAccount()) return;
    if (response.code !== 200) {
      if (response.code !== 404) error = response.msg || m.live_operation_failed();
      return;
    }
    running = response.running;
    provenance = response.provenance ?? {};
    canWrite = response.can_write === true;
    overlay = response.overlay ?? '';
    saved = Object.keys(response.saved ?? {}).length > 0;
    base = { ...response.running, ...response.saved };
    draft = { ...base };
  }

  async function showPreview(event: SubmitEvent) {
    event.preventDefault();
    if (!isCurrentAccount() || busy || !canWrite || preview || !Object.keys(changes).length) return;
    busy = true;
    error = '';
    confirmation = '';
    try {
      const response = await postAccApi('/config_edit_preview', { changes });
      if (!isCurrentAccount()) return;
      if (response.code !== 200) {
        error = response.msg || m.live_operation_failed();
        return;
      }
      preview = { id: response.preview_id, key: remoteKey(), diff: response.diff };
    } finally {
      busy = false;
    }
  }

  async function apply() {
    if (!isCurrentAccount() || busy || !preview) return;
    busy = true;
    error = '';
    try {
      const response = await postAccApi('/config_edit_apply', {
        preview_id: preview.id,
        idempotency_key: preview.key
      });
      if (!isCurrentAccount()) return;
      if (response.code !== 200) {
        if (discardConfigPreview(response.code)) {
          preview = undefined;
          await load();
        }
        error = response.msg || m.live_operation_failed();
        return;
      }
      preview = undefined;
      confirmation = m.live_config_saved();
      await load();
    } finally {
      busy = false;
    }
  }

  onMount(() => {
    mounted = true;
    void load();
    return () => { mounted = false; };
  });

  function runningSource(field: keyof ConfigValues) {
    switch (provenance[field]?.running_source) {
      case 'runtime_override': return m.u6_settings_runtime_override();
      case 'default': return m.u6_settings_default();
      default: return m.u6_settings_runtime();
    }
  }

  function restartState(field: keyof ConfigValues) {
    switch (provenance[field]?.restart_state) {
      case 'unsaved': return m.u6_settings_override_unsaved();
      case 'matches_running': return m.u6_settings_override_matches();
      case 'differs_from_running': return m.u6_settings_override_differs({ value: base[field] });
      default: return '';
    }
  }
</script>

{#if running || error}
  <section class="border-b border-base-300 pb-3 mb-3 space-y-2">
    <h3 class="font-semibold text-sm">{m.live_config_restart_fields()}</h3>
    {#if running}
      <form class="space-y-2" onsubmit={showPreview}>
        <div class="grid gap-2 sm:grid-cols-2 max-w-xl">
          <label class="fieldset min-w-0">
            <span class="label">{m.live_config_display_timezone()}</span>
            <input class="input input-sm w-full" name="display_timezone" required maxlength="128"
              placeholder="Asia/Shanghai" bind:value={draft.display_timezone} disabled={!canWrite || busy || !!preview} />
            <span class="text-xs text-base-content/70">
              {m.live_config_running({ value: running.display_timezone })} · {runningSource('display_timezone')}
            </span>
            {#if restartState('display_timezone')}
              <span class="text-xs text-base-content/70">{restartState('display_timezone')}</span>
            {/if}
          </label>
          <label class="fieldset min-w-0">
            <span class="label">{m.live_config_notice_language()}</span>
            <select class="select select-sm w-full" name="show_lang_code" bind:value={draft.show_lang_code}
              disabled={!canWrite || busy || !!preview}>
              <option value="zh-CN">简体中文</option>
              <option value="en-US">English</option>
            </select>
            <span class="text-xs text-base-content/70">
              {m.live_config_running({ value: running.show_lang_code })} · {runningSource('show_lang_code')}
            </span>
            {#if restartState('show_lang_code')}
              <span class="text-xs text-base-content/70">{restartState('show_lang_code')}</span>
            {/if}
          </label>
        </div>
        {#if canWrite && !preview}
          <button type="submit" class="btn btn-sm btn-outline" disabled={busy || !Object.keys(changes).length}>
            {m.live_config_preview_changes()}
          </button>
        {/if}
      </form>
    {/if}
    {#if preview}
      <div class="space-y-2">
        <h4 class="text-sm font-medium">{m.live_config_preview_changes()}</h4>
        <div class="overflow-x-auto">
          <table class="table table-sm w-auto">
            <thead>
              <tr><th scope="col">{m.config()}</th><th scope="col">{m.live_config_before()}</th><th scope="col">{m.live_config_after()}</th></tr>
            </thead>
            <tbody>
              {#each preview.diff as change (change.field)}
                {#if configFields.includes(change.field)}
                  <tr><th scope="row"><code>{change.field}</code></th><td>{change.before}</td><td>{change.after}</td></tr>
                {/if}
              {/each}
            </tbody>
          </table>
        </div>
        <div class="flex flex-wrap gap-2">
          <button type="button" class="btn btn-sm btn-primary" onclick={apply} disabled={busy}>{m.live_config_confirm_save()}</button>
          <button type="button" class="btn btn-sm btn-ghost" onclick={() => { preview = undefined; error = ''; }} disabled={busy}>
            {m.agent_discard()}
          </button>
        </div>
      </div>
    {/if}
    {#if (preview || saved) && overlay}
      <p class="text-sm text-base-content/70">{m.live_config_restart_with()} <code class="break-all">-config {overlay}</code></p>
    {/if}
    {#if confirmation}<p class="text-sm" role="status">{confirmation}</p>{/if}
    {#if error}<p class="text-sm text-error" role="alert">{error}</p>{/if}
  </section>
{/if}
