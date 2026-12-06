<script lang="ts">
  import { onMount } from 'svelte';
  import { get } from 'svelte/store';
  import { acc } from '$lib/dash/store';
  import { getAccApi, postAccApi } from '$lib/netio';
  import { remoteKey } from '$lib/dash/ops';
  import * as m from '$lib/paraglide/messages';
  import { configAccountIdentity } from './config-edit';
  import { diagnosticFailure } from '$lib/dash/diagnostics';
  import DiagnosticError from '$lib/dash/DiagnosticError.svelte';
  import { Panel, EmptyState } from '$lib/ui';
  import {
    canSendNotificationTest, notificationTestResults, type NotificationChannel, type NotificationTestReason
  } from './notification-test';

  const account = configAccountIdentity(get(acc));
  let currentAccount = false;
  let channels = $state<NotificationChannel[]>();
  let testDelivery = $state<'available' | 'forbidden' | 'unavailable'>();
  const canTest = $derived(canSendNotificationTest(testDelivery, channels ?? []));
  let sending = $state(false);
  let testKey: string | undefined;
  let results = $state<ReturnType<typeof notificationTestResults>>();
  let testNotice = $state<'complete' | 'replayed' | 'busy' | 'forbidden' | 'unavailable' | 'failed'>();
  let status = $state<number>();
  let failure = $state<ReturnType<typeof diagnosticFailure>>();

  onMount(() => {
    currentAccount = true;
    const unsubscribe = acc.subscribe(value => {
      if (account !== configAccountIdentity(value)) currentAccount = false;
    });
    void getAccApi('/settings_notifications').then(response => {
      if (!currentAccount) return;
      status = response.code;
      if (status === 200 && Array.isArray(response.channels)) {
        channels = response.channels;
        testDelivery = response.test_delivery;
      } else failure = diagnosticFailure(status, response.msg);
    });
    return () => {
      currentAccount = false;
      unsubscribe();
    };
  });

  async function sendTest() {
    if (!currentAccount || sending || !canTest || !channels) return;
    sending = true;
    results = undefined;
    testNotice = undefined;
    try {
      testKey ??= remoteKey();
      const response = await postAccApi('/settings_notifications_test', { idempotency_key: testKey });
      if (!currentAccount) return;
      switch (response.code) {
        case 200:
          results = notificationTestResults(response.results, channels);
          testNotice = results ? (response.idempotent === true ? 'replayed' : 'complete') : 'failed';
          if (results) testKey = undefined;
          break;
        case 429: testNotice = 'busy'; break;
        case 401:
        case 403: testDelivery = 'forbidden'; break;
        case 404: testDelivery = 'unavailable'; break;
        default: testNotice = 'failed';
      }
    } catch {
      if (currentAccount) testNotice = 'failed';
    } finally {
      if (currentAccount) sending = false;
    }
  }

  const testNotices = {
    complete: m.u6_settings_test_complete,
    replayed: m.u6_settings_test_replayed,
    busy: m.u6_settings_test_busy,
    failed: m.u6_settings_test_failed,
    forbidden: m.u6_settings_test_forbidden,
    unavailable: m.u6_settings_test_unavailable
  };
  const resultStatuses = {
    sent: m.u6_settings_test_sent,
    failed: m.u6_settings_test_channel_failed,
    skipped: m.u6_settings_test_skipped
  };

  const resultReasons: Record<NotificationTestReason, () => string> = {
    disabled: m.u6_settings_disabled,
    unsupported: m.u6_settings_test_unsupported,
    unverified_relay: m.u6_settings_test_unverified_relay,
    invalid_config: m.u6_settings_test_invalid_config,
    timeout: m.u6_settings_test_timeout,
    connection_failed: m.u6_settings_test_connection_failed,
    provider_rejected: m.u6_settings_test_provider_rejected,
    invalid_response: m.u6_settings_test_invalid_response,
    partial_delivery: m.u6_settings_test_partial_delivery
  };

  const notice = $derived(sending ? undefined
    : testNotice ? testNotices[testNotice]()
    : testDelivery === 'forbidden' || testDelivery === 'unavailable' ? testNotices[testDelivery]()
    : testDelivery === 'available' && !canTest && channels?.length ? m.u6_settings_test_no_testable()
    : undefined);

  function channelType(type: string) {
    switch (type) {
      case 'email': return m.u6_settings_email();
      case 'telegram': return 'Telegram';
      case 'wework': return m.u6_settings_wework();
      default: return m.live_unknown();
    }
  }
</script>

<Panel title={m.u6_settings_notifications()} count={channels?.length || undefined} flush>
  {#snippet actions()}
    {#if canTest}
      <button type="button" class="btn btn-sm" onclick={sendTest} disabled={sending}>
        {#if sending}<span class="loading loading-spinner loading-xs" aria-hidden="true"></span>{/if}
        {sending ? m.u6_settings_test_sending() : m.u6_settings_send_test()}
      </button>
    {/if}
  {/snippet}
  {#if status === undefined}
    <p class="flex items-center gap-2 p-4 text-[0.8125rem] bb-muted" role="status">
      <span class="loading loading-spinner loading-xs" aria-hidden="true"></span>{m.loading()}
    </p>
  {:else if status === 404}
    <EmptyState title={m.u6_settings_notifications_unsupported()} />
  {:else if failure}
    <div class="p-4"><DiagnosticError state={failure} /></div>
  {:else if channels !== undefined}
    {#if channels.length === 0}
      <EmptyState title={m.u6_settings_no_channels()} />
    {:else}
      <table class="table table-sm">
        <thead>
          <tr>
            <th scope="col">{m.u6_settings_channel_type()}</th>
            <th scope="col">{m.u6_settings_channel_scope()}</th>
            <th scope="col">{m.u6_settings_channel_status()}</th>
            {#if results}<th scope="col">{m.u6_settings_test_result()}</th>{/if}
          </tr>
        </thead>
        <tbody>
          {#each channels as channel}
            {@const result = channel.id === undefined ? undefined : results?.[channel.id]}
            <tr>
              <th scope="row" class="font-medium whitespace-nowrap">{channelType(channel.type)}</th>
              <td>{channel.scope === 'account' ? m.u6_settings_account_override() : m.u6_settings_bot_config()}</td>
              <td>
                <span class="badge badge-soft badge-sm whitespace-nowrap {channel.enabled ? 'badge-success' : ''}">
                  {channel.enabled ? m.u6_settings_enabled() : m.u6_settings_disabled()}
                </span>
              </td>
              {#if results}
                <td class="min-w-40">
                  {#if result}
                    <span class="badge badge-soft badge-sm whitespace-nowrap {result.status === 'sent' ? 'badge-success'
                      : result.status === 'failed' ? 'badge-error' : ''}">{resultStatuses[result.status]()}</span>
                    {#if result.reason}
                      <span class="mt-0.5 block text-xs wrap-anywhere bb-muted">{resultReasons[result.reason]()}</span>
                    {/if}
                  {:else}
                    <span class="bb-subtle">{m.u6_settings_test_no_result()}</span>
                  {/if}
                </td>
              {/if}
            </tr>
          {/each}
        </tbody>
      </table>
    {/if}
    <div role="status" class="px-4 text-[0.8125rem] bb-muted {notice ? 'py-2.5' : ''} {notice && channels.length ? 'border-t border-base-300' : ''}">
      {#if sending}<span class="sr-only">{m.u6_settings_test_sending()}</span>{:else if notice}{notice}{/if}
    </div>
  {/if}
</Panel>
