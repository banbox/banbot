<script lang="ts">
  import { onMount } from 'svelte';
  import { get } from 'svelte/store';
  import { acc } from '$lib/dash/store';
  import { getAccApi } from '$lib/netio';
  import * as m from '$lib/paraglide/messages';
  import { configAccountIdentity } from './config-edit';
  import { diagnosticFailure } from '$lib/dash/diagnostics';
  import DiagnosticError from '$lib/dash/DiagnosticError.svelte';

  type Channel = { type: string; scope: string; enabled: boolean };
  const account = configAccountIdentity(get(acc));
  let channels = $state<Channel[]>();
  let testUnavailable = $state(false);
  let status = $state<number>();
  let failure = $state<ReturnType<typeof diagnosticFailure>>();

  onMount(() => {
    let mounted = true;
    void getAccApi('/settings_notifications').then(response => {
      if (!mounted || account !== configAccountIdentity(get(acc))) return;
      status = response.code;
      if (status === 200 && Array.isArray(response.channels)) {
        channels = response.channels;
        testUnavailable = response.test_delivery === 'unavailable';
      } else failure = diagnosticFailure(status, response.msg);
    });
    return () => { mounted = false; };
  });

  function channelType(type: string) {
    switch (type) {
      case 'email': return m.u6_settings_email();
      case 'telegram': return 'Telegram';
      case 'wework': return m.u6_settings_wework();
      default: return m.live_unknown();
    }
  }
</script>

<section class="border-b border-base-300 pb-3 mb-3 space-y-2">
  <h3 class="font-semibold text-sm">{m.u6_settings_notifications()}</h3>
  {#if status === undefined}
    <p class="text-sm" role="status">{m.loading()}</p>
  {:else if status === 404}
    <p class="text-sm text-base-content/70" role="status">{m.u6_settings_notifications_unsupported()}</p>
  {:else if failure}
    <DiagnosticError state={failure} />
  {:else if channels !== undefined}
    {#if channels.length === 0}
      <p class="text-sm">{m.u6_settings_no_channels()}</p>
    {:else}
      <div class="overflow-x-auto">
      <table class="table table-sm max-w-xl">
        <thead>
          <tr>
            <th scope="col">{m.u6_settings_channel_type()}</th>
            <th scope="col">{m.u6_settings_channel_scope()}</th>
            <th scope="col">{m.u6_settings_channel_status()}</th>
          </tr>
        </thead>
        <tbody>
          {#each channels as channel}
            <tr>
              <th scope="row">{channelType(channel.type)}</th>
              <td>{channel.scope === 'account' ? m.u6_settings_account_override() : m.u6_settings_bot_config()}</td>
              <td>{channel.enabled ? m.u6_settings_enabled() : m.u6_settings_disabled()}</td>
            </tr>
          {/each}
        </tbody>
      </table>
      </div>
    {/if}
    {#if testUnavailable}
      <p class="text-sm text-base-content/70">{m.u6_settings_test_unavailable()}</p>
    {/if}
  {/if}
</section>
