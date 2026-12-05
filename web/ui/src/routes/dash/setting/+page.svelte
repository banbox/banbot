<script lang="ts">
  import { onMount } from 'svelte';
  import { getAccApi } from '$lib/netio';
  import * as m from '$lib/paraglide/messages';
  import { displayTimezone } from '$lib/stores/timezone';
  import { fmtDateStrTZ } from '$lib/dateutil';
  import { alerts } from '$lib/stores/alerts';
  import { getOps, remoteKey, runLiveAction } from '$lib/dash/ops';
  import { acc } from '$lib/dash/store';
  import ConfigEdit from './ConfigEdit.svelte';
  import { configAccountIdentity } from './config-edit';

  import TimezoneSelect from '$lib/TimezoneSelect.svelte';

  let content = $state('');
  let opsAvailable = $state(false);
  let canWrite = $state(false);
  let untilMS = $state(0);
  let now = $state(Date.now());
  let paused = $derived(untilMS > now);
  let hours = $state<number | undefined>(1);
  let busy = $state(false);
  let pauseAttempt: { hours: number; enabled: boolean; key: string } | undefined;

  async function loadData() {
    const [cfg, ops] = await Promise.all([getAccApi('/config'), getOps()]);
    content = cfg.data ?? cfg.msg ?? '';
    opsAvailable = ops.code === 200;
    canWrite = opsAvailable && ops.can_write === true;
    untilMS = opsAvailable ? ops.entry_until_ms : 0;
  }

  async function setEntry(enabled: boolean) {
    if (busy || !canWrite || !enabled && (!hours || hours < 1 || hours > 168)) return;
    const disableHours = enabled ? 0 : hours!;
    if (pauseAttempt?.enabled !== enabled || pauseAttempt.hours !== disableHours) {
      pauseAttempt = { hours: disableHours, enabled, key: remoteKey() };
    }
    busy = true;
    try {
      const rsp = await runLiveAction('set_entry_pause', { enabled, disable_hours: disableHours }, pauseAttempt.key);
      if (rsp.code !== 200) {
        alerts.error(rsp.msg || m.live_operation_failed());
        return;
      }
      pauseAttempt = undefined;
      untilMS = rsp.entry_until_ms;
    } finally {
      busy = false;
    }
  }

  onMount(() => {
    loadData();
    const clock = setInterval(() => now = Date.now(), 1000);
    return () => clearInterval(clock);
  });
</script>

<div class="card bg-base-100">
  <div class="card-body p-4">
    <div class="flex justify-between items-center mb-3">
      <h2 class="text-xl font-semibold text-base-content">{m.config()}</h2>
    </div>
    
    <label class="label mb-3">
      {m.timezone()}
      <TimezoneSelect />
    </label>

    {#if opsAvailable}
      <section class="border-y border-base-300 py-3 mb-3">
        <h3 class="font-semibold text-sm">{m.live_account_entry()}</h3>
        <div class="mt-1 text-sm" aria-live="polite">
          {paused ? m.live_entry_paused_until({ time: fmtDateStrTZ(untilMS, undefined, $displayTimezone) }) : m.live_entry_enabled()}
        </div>
        {#if canWrite}
          <form class="flex flex-wrap items-end gap-2 mt-2" onsubmit={event => { event.preventDefault(); setEntry(false); }}>
            <label class="fieldset">
              <span class="label">{m.live_pause_hours()}</span>
              <input class="input input-sm w-24" type="number" min="1" max="168" step="1" required bind:value={hours} />
            </label>
            <button type="submit" class="btn btn-sm btn-primary" disabled={busy}>{m.live_pause_entry()}</button>
            {#if paused}
              <button type="button" class="btn btn-sm btn-outline" disabled={busy} onclick={() => setEntry(true)}>
                {m.live_resume_entry()}
              </button>
            {/if}
          </form>
        {/if}
      </section>
    {/if}
    {#if $acc.account && $acc.token}
      {#key configAccountIdentity($acc)}
        <ConfigEdit />
      {/key}
    {/if}
    <h3 class="font-semibold text-sm">{m.live_config_restart()}</h3>
    <div class="bg-base-200/50 rounded-lg">
      <pre 
        class="p-4 font-mono text-sm w-full h-full whitespace-pre-wrap break-words"
      >{content}</pre>
    </div>
  </div>
</div>
