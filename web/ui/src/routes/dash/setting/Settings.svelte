<script lang="ts">
  import { onMount } from 'svelte';
  import { get } from 'svelte/store';
  import * as m from '$lib/paraglide/messages';
  import { displayTimezone } from '$lib/stores/timezone';
  import { fmtDateStrTZ } from '$lib/dateutil';
  import { getOps, remoteKey, runLiveAction } from '$lib/dash/ops';
  import { acc } from '$lib/dash/store';
  import ConfigEdit from './ConfigEdit.svelte';
  import NotificationSettings from './NotificationSettings.svelte';
  import { configAccountIdentity } from './config-edit';
  import OperationReceipt from '$lib/dash/OperationReceipt.svelte';
  import { operationReceipt, type OperationReceipt as Receipt } from '$lib/dash/operation-receipt';

  import TimezoneSelect from '$lib/TimezoneSelect.svelte';

  const account = configAccountIdentity(get(acc));
  let mounted = false;
  let opsAvailable = $state(false);
  let canWrite = $state(false);
  let untilMS = $state(0);
  let now = $state(Date.now());
  let paused = $derived(untilMS > now);
  let hours = $state<number | undefined>(1);
  let busy = $state(false);
  let receipt = $state<Receipt>();
  let receiptAction = $state('');
  let pauseAttempt: { hours: number; enabled: boolean; key: string } | undefined;

  function isCurrentAccount() {
    return mounted && account === configAccountIdentity(get(acc));
  }

  async function loadData() {
    const ops = await getOps();
    if (!isCurrentAccount()) return;
    opsAvailable = ops.code === 200;
    canWrite = opsAvailable && ops.can_write === true;
    untilMS = opsAvailable ? ops.entry_until_ms : 0;
  }

  async function setEntry(enabled: boolean) {
    if (!isCurrentAccount() || busy || !canWrite || !enabled && (!hours || hours < 1 || hours > 168)) return;
    const disableHours = enabled ? 0 : hours!;
    if (pauseAttempt?.enabled !== enabled || pauseAttempt.hours !== disableHours) {
      pauseAttempt = { hours: disableHours, enabled, key: remoteKey() };
    }
    busy = true;
    receipt = undefined;
    receiptAction = enabled ? m.live_resume_entry() : m.live_pause_entry();
    try {
      const rsp = await runLiveAction('set_entry_pause', { enabled, disable_hours: disableHours }, pauseAttempt.key);
      if (!isCurrentAccount()) return;
      receipt = operationReceipt(rsp);
      if (rsp.code !== 200) return;
      pauseAttempt = undefined;
      untilMS = rsp.entry_until_ms;
    } finally {
      busy = false;
    }
  }

  onMount(() => {
    mounted = true;
    void loadData();
    const clock = setInterval(() => now = Date.now(), 1000);
    return () => {
      mounted = false;
      clearInterval(clock);
    };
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
          <OperationReceipt {receipt} action={receiptAction} />
        {/if}
      </section>
    {/if}
    <ConfigEdit />
    <NotificationSettings />
  </div>
</div>
