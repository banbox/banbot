<script lang="ts">
  import * as m from '$lib/paraglide/messages';
  import Icon from '$lib/Icon.svelte';
  let { state }: { state: 'permission' | 'offline' | 'failure' | 'disabled' } = $props();
  const messages = {
    permission: m.diag_permission, offline: m.diag_offline,
    failure: m.live_operation_failed, disabled: m.diag_disabled
  };
</script>

<p class="flex items-start gap-1.5 text-[0.8125rem] text-error" role="alert">
  <Icon name="alert" class="mt-0.5 size-4 shrink-0" />
  <span class="min-w-0 wrap-anywhere">{messages[state]()}</span>
</p>
