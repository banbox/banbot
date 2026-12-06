<script lang="ts">
  import { onMount } from 'svelte';
  import { get } from 'svelte/store';
  import { acc } from '$lib/dash/store';
  import { getAccApi, postAccApi } from '$lib/netio';
  import { remoteKey } from '$lib/dash/ops';
  import * as m from '$lib/paraglide/messages';
  import { configAccountIdentity, configChanges, configFields, discardConfigPreview } from './config-edit';
  import type { ConfigDiff, ConfigValues } from './config-edit';
  import { Panel, EmptyState } from '$lib/ui';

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
  let loaded = $state(false);
  let unsupported = $state(false);
  const changes = $derived(configChanges(draft, base));

  function isCurrentAccount() {
    return mounted && account === configAccountIdentity(get(acc));
  }

  async function load() {
    const response = await getAccApi('/config_edit');
    if (!isCurrentAccount()) return;
    loaded = true;
    unsupported = response.code === 404;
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

{#snippet provenanceNote(field: keyof ConfigValues)}
  {#if running}
    <span class="text-xs wrap-anywhere bb-subtle">
      {m.live_config_running({ value: running[field] })} ({runningSource(field)})
    </span>
    {#if restartState(field)}
      <span class="text-xs wrap-anywhere bb-subtle">{restartState(field)}</span>
    {/if}
  {/if}
{/snippet}

{#if running || error}
  <Panel title={m.live_config_restart_fields()}>
    {#if running}
      <form class="flex flex-col gap-4" onsubmit={showPreview}>
        <div class="grid gap-x-4 gap-y-3 sm:grid-cols-2">
          <label class="flex min-w-0 flex-col gap-1 text-sm">
            <span class="bb-muted">{m.live_config_display_timezone()}</span>
            <input class="input input-sm w-full" name="display_timezone" required maxlength="128"
              placeholder="Asia/Shanghai" bind:value={draft.display_timezone} disabled={!canWrite || busy || !!preview} />
            {@render provenanceNote('display_timezone')}
          </label>
          <label class="flex min-w-0 flex-col gap-1 text-sm">
            <span class="bb-muted">{m.live_config_notice_language()}</span>
            <select class="select select-sm w-full" name="show_lang_code" bind:value={draft.show_lang_code}
              disabled={!canWrite || busy || !!preview}>
              <option value="zh-CN">简体中文</option>
              <option value="en-US">English</option>
            </select>
            {@render provenanceNote('show_lang_code')}
          </label>
        </div>
        {#if canWrite && !preview}
          <div class="flex justify-end">
            <button type="submit" class="btn btn-sm btn-primary" disabled={busy || !Object.keys(changes).length}>
              {#if busy}<span class="loading loading-spinner loading-xs" aria-hidden="true"></span>{/if}
              {m.live_config_preview_changes()}
            </button>
          </div>
        {:else if !canWrite}
          <p class="text-[0.8125rem] bb-muted">{m.dash_settings_readonly()}</p>
        {/if}
      </form>
    {/if}
    {#if preview}
      <div class="mt-4 space-y-3 border-t border-base-300 pt-4">
        <h3 class="text-sm font-semibold">{m.live_config_preview_changes()}</h3>
        <p class="max-w-prose text-[0.8125rem] bb-muted">{m.dash_config_confirm_desc()}</p>
        <div class="bb-scroll-x -mx-4 overflow-x-auto">
          <table class="table table-sm">
            <thead>
              <tr><th scope="col">{m.dash_config_field()}</th><th scope="col">{m.live_config_before()}</th><th scope="col">{m.live_config_after()}</th></tr>
            </thead>
            <tbody>
              {#each preview.diff as change (change.field)}
                {#if configFields.includes(change.field)}
                  <tr>
                    <th scope="row" class="font-normal"><code class="font-mono text-xs">{change.field}</code></th>
                    <td class="max-w-64 wrap-anywhere bb-muted">{change.before}</td>
                    <td class="max-w-64 wrap-anywhere font-medium">{change.after}</td>
                  </tr>
                {/if}
              {/each}
            </tbody>
          </table>
        </div>
      </div>
    {/if}
    {#if (preview || saved) && overlay}
      <p class="mt-3 text-[0.8125rem] bb-muted">{m.live_config_restart_with()} <code class="rounded bg-base-200 px-1 py-0.5 font-mono text-xs break-all text-base-content">-config {overlay}</code></p>
    {/if}
    {#if confirmation}
      <p class="mt-3 text-[0.8125rem] text-success" role="status">{confirmation}</p>
    {/if}
    {#if error}<p class="mt-3 text-[0.8125rem] text-error" role="alert">{error}</p>{/if}
    {#if preview}
      <div class="mt-4 flex flex-wrap justify-end gap-2">
        <button type="button" class="btn btn-sm btn-ghost" onclick={() => { preview = undefined; error = ''; }} disabled={busy}>
          {m.agent_discard()}
        </button>
        <button type="button" class="btn btn-sm btn-primary" onclick={apply} disabled={busy}>
          {#if busy}<span class="loading loading-spinner loading-xs" aria-hidden="true"></span>{/if}
          {m.live_config_confirm_save()}
        </button>
      </div>
    {/if}
  </Panel>
{:else if unsupported}
  <Panel>
    <EmptyState icon="setting" title={m.dash_config_unsupported_title()} description={m.dash_config_unsupported_desc()} />
  </Panel>
{:else if !loaded}
  <Panel>
    <p class="flex items-center gap-2 text-[0.8125rem] bb-muted" role="status">
      <span class="loading loading-spinner loading-xs" aria-hidden="true"></span>{m.loading()}
    </p>
  </Panel>
{/if}
